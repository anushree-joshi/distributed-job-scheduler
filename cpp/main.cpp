#include "scheduler.h"
#include <chrono>
#include <thread>

int main() {
    Scheduler scheduler(3);
    scheduler.start();

    // Job 1 - high priority, will succeed
    Job job1;
    job1.id = 1;
    job1.name = "ETL-Pipeline";
    job1.priority = 10;
    job1.retries = 0;
    job1.max_retries = 3;
    job1.task = []() -> bool {
        std::this_thread::sleep_for(std::chrono::milliseconds(100));
        return true;
    };

    // Job 2 - low priority, will fail and retry
    Job job2;
    job2.id = 2;
    job2.name = "Data-Ingestion";
    job2.priority = 5;
    job2.retries = 0;
    job2.max_retries = 2;
    job2.task = []() -> bool {
        std::this_thread::sleep_for(std::chrono::milliseconds(50));
        return false;
    };

    // Job 3 - medium priority, will succeed
    Job job3;
    job3.id = 3;
    job3.name = "Model-Training";
    job3.priority = 7;
    job3.retries = 0;
    job3.max_retries = 1;
    job3.task = []() -> bool {
        std::this_thread::sleep_for(std::chrono::milliseconds(200));
        return true;
    };

    scheduler.submit(job1);
    scheduler.submit(job2);
    scheduler.submit(job3);

    std::this_thread::sleep_for(std::chrono::seconds(3));
    scheduler.stop();

    std::cout << "\n[Scheduler] All jobs processed. Shutting down." << std::endl;
    return 0;
}
