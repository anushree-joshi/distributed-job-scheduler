#ifndef SCHEDULER_H
#define SCHEDULER_H

#include <iostream>
#include <queue>
#include <vector>
#include <thread>
#include <mutex>
#include <condition_variable>
#include <functional>
#include <string>
#include <atomic>
#include <chrono>

struct Job {
    int id;
    int priority;
    int retries;
    int max_retries;
    std::string name;
    std::function<bool()> task;

    bool operator<(const Job& other) const {
        return priority < other.priority;
    }
};

class Scheduler {
public:
    Scheduler(int num_workers);
    ~Scheduler();
    void submit(Job job);
    void start();
    void stop();

private:
    void worker_loop();

    std::priority_queue<Job> job_queue;
    std::vector<std::thread> workers;
    std::mutex queue_mutex;
    std::condition_variable cv;
    std::atomic<bool> running;
    int num_workers;
};

#endif
