// The same actor in C++20, with its mailbox and the scheduler's run queue in plain sight.
// Build with clang++ -std=c++20 actor_noflag.cpp, and run it to count 100000 ticks from four threads.
#include <atomic>
#include <condition_variable>
#include <cstdio>
#include <deque>
#include <functional>
#include <latch>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

// ---8<--- listing starts
struct Actor {
  std::function<void(const std::string&)> behavior;
  std::mutex lock;                     // guards just the mailbox
  std::deque<std::string> mailbox;
  std::atomic<bool> scheduled{false};
};
// ---8<--- listing pauses

class Scheduler {
 public:
  explicit Scheduler(int threads, int throughput = 5) : throughput(throughput) {
    for (int i = 0; i < threads; ++i)
      workers.emplace_back([this](std::stop_token stop) { work(stop); });
  }
  void tell(Actor& a, std::string m);

 private:
  void work(std::stop_token stop);
  void enqueue(Actor* a) {
    { std::lock_guard g(lock); run_queue.push_back(a); }
    ready.notify_one();
  }
  Actor* next(std::stop_token stop) {    // blocks until an actor is runnable, or stop
    std::unique_lock g(lock);
    if (!ready.wait(g, stop, [&] { return !run_queue.empty(); })) return nullptr;
    Actor* a = run_queue.front();
    run_queue.pop_front();
    return a;
  }
  static bool take(Actor& a, std::string& m) {
    std::lock_guard g(a.lock);
    if (a.mailbox.empty()) return false;
    m = std::move(a.mailbox.front());
    a.mailbox.pop_front();
    return true;
  }
  static bool has_mail(Actor& a) {
    std::lock_guard g(a.lock);
    return !a.mailbox.empty();
  }

  const int throughput;
  std::mutex lock;
  std::condition_variable_any ready;
  std::deque<Actor*> run_queue;          // actors with mail waiting
  std::vector<std::jthread> workers;     // declared last, so joined first
};

// ---8<--- listing resumes
void Scheduler::tell(Actor& a, std::string m) {
  { std::lock_guard g(a.lock); a.mailbox.push_back(std::move(m)); }
  enqueue(&a);    // the one change: always enqueue, so two workers can run the actor at once
}

void Scheduler::work(std::stop_token stop) {
  while (Actor* a = next(stop)) {
    std::string m;
    for (int i = 0; i < throughput && take(*a, m); ++i)
      a->behavior(m);
    a->scheduled = false;
    if (has_mail(*a) && !a->scheduled.exchange(true)) enqueue(a);
  }
}
// ---8<--- listing ends

int main() {
  long count = 0;                        // the actor's state, a plain long with no lock
  std::atomic<long> handled{0};          // counted apart from the state, so the run ends even if count is wrong
  std::latch done(1);
  Actor counter{.behavior = [&](const std::string&) { ++count; if (++handled == 100000) done.count_down(); }};
  Scheduler scheduler(4);                // declared after the actor, so its workers stop first
  {
    std::vector<std::jthread> senders;
    for (int t = 0; t < 4; ++t)
      senders.emplace_back([&] { for (int i = 0; i < 25000; ++i) scheduler.tell(counter, "tick"); });
  }
  done.wait();
  std::printf("%ld\n", count);
}
