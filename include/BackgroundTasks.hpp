#pragma once

#include <condition_variable>
#include <functional>
#include <mutex>
#include <thread>
#include <utility>

namespace hft {

// Tracks short-lived background tasks (snapshot fetches, REST
// reconciliation/balance queries) so a client can wait for them during
// shutdown instead of detaching threads that may still touch client
// members after the client is destroyed.
//
// Tasks are fire-and-forget from the caller's perspective, but shutdown()
// blocks until every task that was actually started has finished. New
// tasks submitted after shutdown() has begun are dropped (run() returns
// false), so a late poll during teardown cannot resurrect work.
//
// Callers must ensure a task cannot wait forever: the network calls these
// tasks perform should have socket timeouts, otherwise shutdown() inherits
// that delay.
class BackgroundTasks {
public:
    BackgroundTasks() = default;
    ~BackgroundTasks() { shutdown(); }

    BackgroundTasks(const BackgroundTasks&) = delete;
    BackgroundTasks& operator=(const BackgroundTasks&) = delete;

    // Starts `task` on a detached thread. Returns false if shutdown is
    // already in progress (the task was not started). Exceptions thrown by
    // the task are swallowed here -- the tasks themselves log failures --
    // so the active-task count is always decremented.
    bool run(std::function<void()> task) {
        {
            std::lock_guard lock(mutex_);
            if (stopping_) return false;
            ++active_;
        }

        try {
            std::thread([this, task = std::move(task)]() mutable {
                try {
                    task();
                } catch (...) {
                    // Task-level code logs its own failures; this is only
                    // here to keep the accounting correct on an unexpected
                    // throw.
                }
                std::lock_guard lock(mutex_);
                --active_;
                cv_.notify_all();
            }).detach();
        } catch (...) {
            std::lock_guard lock(mutex_);
            --active_;
            cv_.notify_all();
            return false;
        }
        return true;
    }

    // Idempotent. Waits for all currently-running tasks to finish. Must not
    // be called from inside a task (that would deadlock).
    void shutdown() {
        std::unique_lock lock(mutex_);
        stopping_ = true;
        cv_.wait(lock, [this] { return active_ == 0; });
    }

private:
    std::mutex mutex_;
    std::condition_variable cv_;
    size_t active_ = 0;
    bool stopping_ = false;
};

} // namespace hft
