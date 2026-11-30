# Redis Job Queue

[![crates.io](https://img.shields.io/crates/v/rjq.svg)](https://crates.io/crates/rjq)
[![CI](https://github.com/neurophant/rjq/actions/workflows/ci.yml/badge.svg)](https://github.com/neurophant/rjq/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)
[![built with punchtape](https://punchtape.dev/assets/badge.svg)](https://github.com/neurophant/punchtape)

A simple job queue on Redis: enqueue a job, run it on a worker thread, and
read its status and result back. The queue is synchronous and starts one
thread per job.

## Documentation

https://docs.rs/rjq/

## Requirements

- Rust 1.89 or later.
- A reachable Redis server. The queue uses only long-standing commands; the
  test suite runs against Redis 8.

## Guarantees and limitations

Read this before relying on the queue.

- A worker claims a job with `BLPOP`, which removes it from the queue. A
  worker that dies while processing a job does not put it back: the job stays
  `LOST` and is never run again.
- A job that fails, or is lost, is not retried.
- A job runs on its own thread. When a job is reported lost, its thread is
  not stopped: it finishes on its own and its result is discarded.
- Every method opens its own connection to Redis.
- By default `work` panics when a job is lost. Pass `fall: Some(false)` to
  change that.

## Enqueue jobs

```rust
use std::thread::sleep;
use std::time::Duration;
use rjq::Queue;

fn main() {
    let queue = Queue::new("redis://localhost/", "rjq");
    let mut uuids = Vec::new();

    for _ in 0..10 {
        sleep(Duration::from_millis(100));
        uuids.push(queue.enqueue(vec![], 30).unwrap());
    }

    sleep(Duration::from_millis(10000));

    for uuid in uuids.iter() {
        let status = queue.status(uuid).unwrap();
        let result = queue.result(uuid).unwrap().unwrap();
        println!("{} {:?} {}", uuid, status, result);
    }
}
```

## Queue worker

```rust
use std::error::Error;
use std::thread::sleep;
use std::time::Duration;
use rjq::Queue;

fn main() {
    fn process(uuid: String, _: Vec<String>) -> Result<String, Box<dyn Error>> {
        sleep(Duration::from_millis(1000));
        println!("{}", uuid);
        Ok(format!("hi from {}", uuid))
    }

    let queue = Queue::new("redis://localhost/", "rjq");
    queue
        .work(
            process,
            None,        // wait for a job up to 10 seconds
            Some(5),     // give a job 5 seconds
            Some(10),    // check a running job 10 times a second
            None,        // keep a result 30 seconds
            Some(false), // do not panic when a job is lost
            None,        // work forever
        )
        .unwrap();
}
```

## Job status

| Status | Meaning |
|---|---|
| `QUEUED` | the job waits for a worker |
| `RUNNING` | a worker is processing the job |
| `LOST` | the job did not finish within its timeout |
| `FINISHED` | the job's function returned `Ok` |
| `FAILED` | the job's function returned `Err` |

## Queue methods

### Init queue

```rust
pub fn new(url: &str, name: &str) -> Queue;
```

**url** - Redis URL

**name** - queue name

Returns the **queue**

### Drop queue jobs

```rust
pub fn drop(&self) -> Result<(), Box<dyn Error>>;
```

### Enqueue job

```rust
pub fn enqueue(&self, args: Vec<String>, expire: usize) -> Result<String, Box<dyn Error>>;
```

**args** - job arguments

**expire** - if a job has not been started by a worker within this many
seconds, it expires

Returns the job's **UUID**

### Get job status

```rust
pub fn status(&self, uuid: &str) -> Result<Status, Box<dyn Error>>;
```

**uuid** - job unique identifier

Returns the job's **status**. A job that expired, or never existed, is an
error.

### Work on queue

```rust
pub fn work<F: Fn(String, Vec<String>) -> Result<String, Box<dyn Error>> + Send + Sync + 'static>(
    &self,
    fun: F,
    wait: Option<usize>,
    timeout: Option<usize>,
    freq: Option<usize>,
    expire: Option<usize>,
    fall: Option<bool>,
    infinite: Option<bool>,
) -> Result<(), Box<dyn Error>>;
```

**fun** - the worker function: it receives the job's UUID and its arguments
and returns the job's result

**wait** - seconds to wait for a job before checking again; 10 by default

**timeout** - seconds a job gets before it is marked lost; 30 by default

**freq** - how many times a second a running job is checked; 1 by default

**expire** - seconds a result is kept after the job ended; 30 by default

**fall** - panic when a job is lost; `true` by default

**infinite** - work forever; `true` by default. With `false`, `work` returns
after the first job, or when no job arrived within `wait`

### Get job result

```rust
pub fn result(&self, uuid: &str) -> Result<Option<String>, Box<dyn Error>>;
```

**uuid** - job unique identifier

Returns the job's **result**: `None` while the job is not finished, has
failed, or was lost. A job that expired, or never existed, is an error.

## Run tests

The integration tests need Redis on `localhost:6379`:

```bash
docker run --rm -p 6379:6379 redis:8-alpine
cargo test
```

CI runs the same tests against a Redis service container.

## License

MIT. See [LICENSE](LICENSE). Changes between versions are listed in
[CHANGELOG.md](CHANGELOG.md).
