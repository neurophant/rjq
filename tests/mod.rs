use std::error::Error;
use std::thread::sleep;
use std::time::Duration;

use rjq::{Queue, Status};

type JobFn = fn(String, Vec<String>) -> Result<String, Box<dyn Error>>;

/// Run one job on the queue: wait for it a second at the most, give it five seconds checked
/// once a second, keep the result five seconds, and do not panic on a lost job.
fn process_one(queue: &Queue, fun: JobFn) {
    queue
        .work(
            fun,
            Some(1),
            Some(5),
            Some(1),
            Some(5),
            Some(false),
            Some(false),
        )
        .unwrap();
}

fn fn_ok(_: String, _: Vec<String>) -> Result<String, Box<dyn Error>> {
    sleep(Duration::from_millis(1000));
    Ok("ok".to_string())
}

fn fn_err(_: String, _: Vec<String>) -> Result<String, Box<dyn Error>> {
    sleep(Duration::from_millis(1000));
    Err(From::from("err"))
}

#[test]
fn test_job_queued() {
    let queue = Queue::new("redis://localhost/", "test-queued");
    queue.drop().unwrap();

    let uuid = queue.enqueue(vec![], 5).unwrap();

    assert_eq!(queue.status(&uuid).unwrap(), Status::QUEUED);
}

#[test]
fn test_job_expired() {
    let queue = Queue::new("redis://localhost/", "test-expired");
    queue.drop().unwrap();

    let uuid = queue.enqueue(vec![], 1).unwrap();
    assert_eq!(queue.status(&uuid).unwrap(), Status::QUEUED);
    sleep(Duration::from_millis(2000));

    // The job was reachable a moment ago, so an error now is its expiry and nothing else.
    assert!(queue.status(&uuid).is_err());
}

#[test]
fn test_job_finished() {
    let queue = Queue::new("redis://localhost/", "test-finished");
    queue.drop().unwrap();

    let uuid = queue.enqueue(vec![], 10).unwrap();
    process_one(&queue, fn_ok);

    assert_eq!(queue.status(&uuid).unwrap(), Status::FINISHED);
}

#[test]
fn test_job_result() {
    let queue = Queue::new("redis://localhost/", "test-result");
    queue.drop().unwrap();

    let uuid = queue.enqueue(vec![], 10).unwrap();
    process_one(&queue, fn_ok);

    assert_eq!(queue.result(&uuid).unwrap().unwrap(), "ok");
}

#[test]
fn test_job_failed() {
    let queue = Queue::new("redis://localhost/", "test-failed");
    queue.drop().unwrap();

    let uuid = queue.enqueue(vec![], 10).unwrap();
    process_one(&queue, fn_err);

    assert_eq!(queue.status(&uuid).unwrap(), Status::FAILED);
}

#[test]
fn test_job_lost() {
    fn fn_slow(_: String, _: Vec<String>) -> Result<String, Box<dyn Error>> {
        sleep(Duration::from_millis(10000));
        Ok("ok".to_string())
    }

    let queue = Queue::new("redis://localhost/", "test-lost");
    queue.drop().unwrap();

    let uuid = queue.enqueue(vec![], 10).unwrap();
    process_one(&queue, fn_slow);

    assert_eq!(queue.status(&uuid).unwrap(), Status::LOST);
}
