use std::thread;
use std::time::Duration;

use threadpool::ThreadPool;

fn main() {
    let pool = ThreadPool::new(2);

    for i in 1..=10 {
        println!("Main: submitting job; {i}");

        pool.execute(move || {
            println!("Job {i}: starting");
            thread::sleep(Duration::from_secs(1));
            println!("Job {i}: finished");
        });

        println!("Main: job {i} accepted");
    }

    println!("All jobs completed");
}
