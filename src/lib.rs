//! Redis job queue and worker crate.
//!
//! A job is a list of string arguments stored in Redis under a random UUID.
//! Enqueue it with [`Queue::enqueue`], run it on a worker thread with
//! [`Queue::work`], and read its [`Status`] and result back. The queue is
//! synchronous and starts one thread per job; the README states what it does
//! and does not guarantee.
//!
//! # Enqueue jobs
//!
//! ```rust,no_run
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! use std::thread::sleep;
//! use std::time::Duration;
//! use rjq::Queue;
//!
//! let queue = Queue::new("redis://localhost/", "rjq");
//! let mut uuids = Vec::new();
//!
//! for _ in 0..10 {
//!     sleep(Duration::from_millis(100));
//!     uuids.push(queue.enqueue(vec![], 30)?);
//! }
//!
//! sleep(Duration::from_millis(10000));
//!
//! for uuid in uuids.iter() {
//!     let status = queue.status(uuid)?;
//!     let result = queue.result(uuid)?.unwrap();
//!     println!("{} {:?} {}", uuid, status, result);
//! }
//! # Ok(())
//! # }
//! ```
//!
//! # Work on jobs
//!
//! ```rust,no_run
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! use std::error::Error;
//! use std::thread::sleep;
//! use std::time::Duration;
//! use rjq::Queue;
//!
//! fn process(uuid: String, _: Vec<String>) -> Result<String, Box<dyn Error>> {
//!     sleep(Duration::from_millis(1000));
//!     println!("{}", uuid);
//!     Ok(format!("hi from {}", uuid))
//! }
//!
//! let queue = Queue::new("redis://localhost/", "rjq");
//! queue.work(process, None, Some(60), None, Some(30), Some(false), None)?;
//! # Ok(())
//! # }
//! ```

#![deny(missing_docs)]

use std::error::Error;
use std::sync::Arc;
use std::sync::mpsc::channel;
use std::thread;
use std::thread::sleep;
use std::time::Duration;

use redis::{Client, Commands};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Status of a job in the queue.
#[derive(Debug, PartialEq, Serialize, Deserialize)]
pub enum Status {
    /// Job is queued and waits for a worker.
    QUEUED,
    /// Job is being processed by a worker.
    RUNNING,
    /// Job was not finished within its timeout.
    LOST,
    /// Job finished successfully.
    FINISHED,
    /// Job failed: its function returned an error.
    FAILED,
}

#[derive(Debug, Serialize, Deserialize)]
struct Job {
    uuid: String,
    status: Status,
    args: Vec<String>,
    result: Option<String>,
}

impl Job {
    fn new(args: Vec<String>) -> Job {
        Job {
            uuid: Uuid::new_v4().to_string(),
            status: Status::QUEUED,
            args,
            result: None,
        }
    }
}

/// Write `value` under `key` so that the key expires after `seconds`.
fn set_expiring(
    conn: &mut redis::Connection,
    key: &str,
    value: String,
    seconds: u64,
) -> redis::RedisResult<()> {
    redis::cmd("SET")
        .arg(key)
        .arg(value)
        .arg("EX")
        .arg(seconds)
        .query(conn)
}

/// A job queue living in Redis.
#[derive(Debug)]
pub struct Queue {
    /// Redis url
    url: String,
    /// Queue name
    name: String,
}

impl Queue {
    /// Init new queue object
    ///
    /// `url` - redis url to connect
    ///
    /// `name` - queue name
    pub fn new(url: &str, name: &str) -> Queue {
        Queue {
            url: url.to_string(),
            name: name.to_string(),
        }
    }

    /// Delete enqueued jobs
    pub fn drop(&self) -> Result<(), Box<dyn Error>> {
        let client = Client::open(self.url.as_str())?;
        let mut conn = client.get_connection()?;

        let _: () = conn.del(format!("{}:uuids", self.name))?;

        Ok(())
    }

    /// Enqueue new job
    ///
    /// `args` - job arguments
    ///
    /// `expire` - job expiration time in seconds, if hasn't started during this time it will be
    /// removed
    ///
    /// Returns unique job identifier
    pub fn enqueue(&self, args: Vec<String>, expire: usize) -> Result<String, Box<dyn Error>> {
        let client = Client::open(self.url.as_str())?;
        let mut conn = client.get_connection()?;

        let job = Job::new(args);

        // One transaction, so a job is never stored without being listed, nor listed without
        // being stored.
        let _: () = redis::pipe()
            .atomic()
            .cmd("SET")
            .arg(format!("{}:{}", self.name, job.uuid))
            .arg(serde_json::to_string(&job)?)
            .arg("EX")
            .arg(expire as u64)
            .ignore()
            .cmd("RPUSH")
            .arg(format!("{}:uuids", self.name))
            .arg(&job.uuid)
            .ignore()
            .query(&mut conn)?;

        Ok(job.uuid)
    }

    /// Get job status
    ///
    /// `uuid` - unique job identifier
    ///
    /// Returns job status. A job that expired or never existed is an error.
    pub fn status(&self, uuid: &str) -> Result<Status, Box<dyn Error>> {
        let client = Client::open(self.url.as_str())?;
        let mut conn = client.get_connection()?;

        let json: String = conn.get(format!("{}:{}", self.name, uuid))?;
        let job: Job = serde_json::from_str(&json)?;

        Ok(job.status)
    }

    /// Work on queue, process enqueued jobs
    ///
    /// `fun` - function that would work on jobs
    ///
    /// `wait` - timeout in seconds to wait for one iteration of BLPOP, 10 by default
    ///
    /// `timeout` - timeout in seconds, if job hasn't been completed during this time, it will be
    /// marked as lost, 30 by default
    ///
    /// `freq` - frequency of checking job status while counting on timeout, number of checks per
    /// second, 1 by default
    ///
    /// `expire` - job result expiration time in seconds, 30 by default
    ///
    /// `fall` - panic if job was lost, true by default
    ///
    /// `infinite` - process jobs infinitely, true by default
    ///
    /// # Panics
    ///
    /// Panics when a job is lost and `fall` is true, which is the default.
    // The parameters stay as they are until a configuration struct replaces them; that change
    // breaks the public API and is not made here.
    #[allow(clippy::too_many_arguments)]
    pub fn work<
        F: Fn(String, Vec<String>) -> Result<String, Box<dyn Error>> + Send + Sync + 'static,
    >(
        &self,
        fun: F,
        wait: Option<usize>,
        timeout: Option<usize>,
        freq: Option<usize>,
        expire: Option<usize>,
        fall: Option<bool>,
        infinite: Option<bool>,
    ) -> Result<(), Box<dyn Error>> {
        let wait = wait.unwrap_or(10);
        let timeout = timeout.unwrap_or(30);
        let freq = freq.unwrap_or(1);
        let expire = expire.unwrap_or(30);
        let fall = fall.unwrap_or(true);
        let infinite = infinite.unwrap_or(true);

        let client = Client::open(self.url.as_str())?;
        let mut conn = client.get_connection()?;

        let afun = Arc::new(fun);
        let uuids_key = format!("{}:uuids", self.name);
        loop {
            let uuids: Option<[String; 2]> = conn.blpop(&uuids_key, wait as f64)?;
            let Some([_, uuid]) = uuids else {
                if !infinite {
                    break;
                }
                continue;
            };

            let key = format!("{}:{}", self.name, uuid);
            let json: String = match conn.get(&key) {
                Ok(o) => o,
                Err(_) => {
                    if !infinite {
                        break;
                    }
                    continue;
                }
            };

            let mut job: Job = serde_json::from_str(&json)?;

            job.status = Status::RUNNING;
            set_expiring(
                &mut conn,
                &key,
                serde_json::to_string(&job)?,
                (timeout + expire) as u64,
            )?;

            let (tx, rx) = channel();
            let cafun = afun.clone();
            let cuuid = uuid.clone();
            let cargs = job.args.clone();
            thread::spawn(move || {
                let r = match cafun(cuuid, cargs) {
                    Ok(o) => (Status::FINISHED, Some(o)),
                    Err(_) => (Status::FAILED, None),
                };
                tx.send(r).unwrap_or(())
            });

            let interval = Duration::from_secs(1) / (freq as u32).max(1);
            for _ in 0..(timeout * freq) {
                let (status, result) = rx.try_recv().unwrap_or((Status::RUNNING, None));
                job.status = status;
                job.result = result;
                if job.status != Status::RUNNING {
                    break;
                }
                sleep(interval);
            }
            if job.status == Status::RUNNING {
                job.status = Status::LOST;
            }
            set_expiring(&mut conn, &key, serde_json::to_string(&job)?, expire as u64)?;

            if fall && job.status == Status::LOST {
                panic!("LOST");
            }

            if !infinite {
                break;
            }
        }

        Ok(())
    }

    /// Get job result
    ///
    /// `uuid` - unique job identifier
    ///
    /// Returns job result. A job that expired or never existed is an error; a job without a
    /// result answers `None`.
    pub fn result(&self, uuid: &str) -> Result<Option<String>, Box<dyn Error>> {
        let client = Client::open(self.url.as_str())?;
        let mut conn = client.get_connection()?;

        let json: String = conn.get(format!("{}:{}", self.name, uuid))?;
        let job: Job = serde_json::from_str(&json)?;

        Ok(job.result)
    }
}
