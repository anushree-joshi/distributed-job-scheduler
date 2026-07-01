#include "scheduler.h"

Scheduler::Scheduler(int num_workers) : running(false), num_workers(num_workers) {}

Scheduler::~Scheduler() {
    stop();
}

void Scheduler::submit(Job job) {
    {
        std::unique_lock<std::mutex> lock(queue_mutex);
        job_queue.push(job);
    }
    cv.notify_one();
}

void Scheduler::start() {
    running = true;
    for (int i = 0; i < num_workers; i++) {
        workers.emplace_back(&Scheduler::worker_loop, this);
    }
}

void Scheduler::stop() {
    running = false;
    cv.notify_all();
    for (auto& t : workers) {
        if (t.joinable()) t.join();
    }
}

void Scheduler::worker_loop() {
    while (running) {
        Job job;
        {
            std::unique_lock<std::mutex> lock(queue_mutex);
            cv.wait(lock, [this] {
                return !job_queue.empty() || !running;
            });

            if (!running && job_queue.empty()) return;

            job = job_queue.top();
            job_queue.pop();
        }

        std::cout << "[Worker] Running job: " << job.name 
                  << " (priority: " << job.priority << ")" << std::endl;

        bool success = job.task();

        if (!success && job.retries < job.max_retries) {
            job.retries++;
            std::cout << "[Retry] Job " << job.name 
                      << " failed. Retry " << job.retries 
                      << "/" << job.max_retries << std::endl;
            submit(job);
        } else if (!success) {
            std::cout << "[Failed] Job " << job.name 
                      << " exceeded max retries." << std::endl;
        } else {
            std::cout << "[Done] Job " << job.name 
                      << " completed successfully." << std::endl;
        }
    }
}
