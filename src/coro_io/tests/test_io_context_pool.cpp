#include <async_simple/coro/SyncAwait.h>
#include <doctest.h>

#include <string>
#include <thread>
#include <ylt/coro_io/io_context_pool.hpp>

#ifdef __linux__
#include <chrono>
#include <cstdlib>
#include <future>
#include <optional>
#include <vector>
#endif

using namespace async_simple::coro;

TEST_CASE("test ExecutorWrapper user data functionality") {
  SUBCASE("test set_data and get_data") {
    asio::io_context io_ctx;
    coro_io::ExecutorWrapper<> executor(io_ctx.get_executor());

    // 测试存储和获取字符串数据
    std::string test_key = "test_string";
    std::string test_value = "Hello World";
    executor.set_data(test_key, test_value);

    std::string* retrieved_value = executor.get_data<std::string>(test_key);
    CHECK(retrieved_value != nullptr);
    CHECK(*retrieved_value == test_value);
  }

  SUBCASE("test get_data with non-existent key") {
    asio::io_context io_ctx;
    coro_io::ExecutorWrapper<> executor(io_ctx.get_executor());

    std::string* retrieved_value =
        executor.get_data<std::string>("non_existent_key");
    CHECK(retrieved_value == nullptr);
  }

  SUBCASE("test set_data and get_data with different types") {
    asio::io_context io_ctx;
    coro_io::ExecutorWrapper<> executor(io_ctx.get_executor());

    // 存储整数
    executor.set_data("int_value", 42);
    int* int_ptr = executor.get_data<int>("int_value");
    CHECK(int_ptr != nullptr);
    CHECK(*int_ptr == 42);

    // 存储布尔值
    executor.set_data("bool_value", true);
    bool* bool_ptr = executor.get_data<bool>("bool_value");
    CHECK(bool_ptr != nullptr);
    CHECK(*bool_ptr == true);

    // 存储浮点数
    executor.set_data("float_value", 3.14f);
    float* float_ptr = executor.get_data<float>("float_value");
    CHECK(float_ptr != nullptr);
    CHECK(*float_ptr == 3.14f);
  }

  SUBCASE("test get_data_with_default") {
    asio::io_context io_ctx;
    coro_io::ExecutorWrapper<> executor(io_ctx.get_executor());

    // 测试获取不存在的键，应该创建默认值
    int* default_int = executor.get_data_with_default<int>("default_int");
    CHECK(default_int != nullptr);
    CHECK(*default_int == 0);  // int类型的默认值

    // 修改默认值
    *default_int = 100;
    int* retrieved_int = executor.get_data<int>("default_int");
    CHECK(retrieved_int != nullptr);
    CHECK(*retrieved_int == 100);

    // 测试自定义类型的默认值
    std::string* default_str =
        executor.get_data_with_default<std::string>("default_str");
    CHECK(default_str != nullptr);
    CHECK(*default_str == "");  // string类型的默认值
  }

  SUBCASE("test clear_all_data") {
    asio::io_context io_ctx;
    coro_io::ExecutorWrapper<> executor(io_ctx.get_executor());

    // 设置一些数据
    executor.set_data("key1", std::string("value1"));
    executor.set_data("key2", 123);

    // 验证数据存在
    std::string* str_ptr = executor.get_data<std::string>("key1");
    int* int_ptr = executor.get_data<int>("key2");
    CHECK(str_ptr != nullptr);
    CHECK(int_ptr != nullptr);
    CHECK(*str_ptr == "value1");
    CHECK(*int_ptr == 123);

    // 清除所有数据
    executor.clear_all_data();

    // 验证数据已被清除
    str_ptr = executor.get_data<std::string>("key1");
    int_ptr = executor.get_data<int>("key2");
    CHECK(str_ptr == nullptr);
    CHECK(int_ptr == nullptr);

    // 但默认值应该被创建
    str_ptr = executor.get_data_with_default<std::string>("key1");
    CHECK(str_ptr != nullptr);
    CHECK(*str_ptr == "");
  }

  SUBCASE("test ExecutorWrapper with io_context_pool") {
    coro_io::io_context_pool pool(2);

    // 获取执行器并测试数据存储
    auto* executor = pool.get_executor();
    executor->set_data("pool_data", std::string("test_data"));

    std::string* retrieved = executor->get_data<std::string>("pool_data");
    CHECK(retrieved != nullptr);
    CHECK(*retrieved == "test_data");

    // 测试从不同线程获取的执行器具有独立的数据存储
    auto* executor2 = pool.get_executor();
    std::string* retrieved2 = executor2->get_data<std::string>("pool_data");
    CHECK(retrieved2 == nullptr);
    executor2->set_data("pool_data", std::string("test_data2"));
    retrieved2 = executor2->get_data<std::string>("pool_data");
    CHECK(retrieved2 != nullptr);
    CHECK(*retrieved2 == "test_data2");
    CHECK(*retrieved == "test_data");
    CHECK(retrieved != retrieved2);
  }

  SUBCASE("test multiple data types in same executor") {
    asio::io_context io_ctx;
    coro_io::ExecutorWrapper<> executor(io_ctx.get_executor());

    // 存储多种类型的数据
    executor.set_data("string_val", std::string("test"));
    executor.set_data("int_val", 42);
    executor.set_data("bool_val", true);
    executor.set_data("double_val", 3.14159);

    // 检索并验证所有数据
    auto* str_val = executor.get_data<std::string>("string_val");
    auto* int_val = executor.get_data<int>("int_val");
    auto* bool_val = executor.get_data<bool>("bool_val");
    auto* double_val = executor.get_data<double>("double_val");

    CHECK(str_val != nullptr);
    CHECK(int_val != nullptr);
    CHECK(bool_val != nullptr);
    CHECK(double_val != nullptr);

    CHECK(*str_val == "test");
    CHECK(*int_val == 42);
    CHECK(*bool_val == true);
    CHECK(*double_val == 3.14159);
  }

  SUBCASE("test executor data persistence after tasks") {
    asio::io_context io_ctx;
    coro_io::ExecutorWrapper<> executor(io_ctx.get_executor());

    // 设置数据
    executor.set_data("persistent_data", 100);

    // 执行一个任务，确保数据仍然存在
    bool task_executed = false;
    executor.schedule([&task_executed, &executor]() {
      task_executed = true;
      auto* data = executor.get_data<int>("persistent_data");
      CHECK(data != nullptr);
      CHECK(*data == 100);
    });

    // 运行一次循环来处理任务
    io_ctx.run_one();

    CHECK(task_executed);

    // 验证任务执行后数据仍然存在
    auto* data_after_task = executor.get_data<int>("persistent_data");
    CHECK(data_after_task != nullptr);
    CHECK(*data_after_task == 100);
  }
}

#ifdef __linux__
namespace {
class scoped_env {
 public:
  explicit scoped_env(const char* name) : name_(name) {
    if (const char* value = std::getenv(name_)) {
      original_ = value;
    }
  }

  ~scoped_env() {
    if (original_) {
      setenv(name_, original_->c_str(), 1);
    }
    else {
      unsetenv(name_);
    }
  }

  void set(const char* value) const {
    REQUIRE((value ? setenv(name_, value, 1) : unsetenv(name_)) == 0);
  }

 private:
  const char* name_;
  std::optional<std::string> original_;
};

void check_worker_affinity(bool cpu_affinity, const std::vector<int>& expected) {
  coro_io::io_context_pool pool(expected.size(), cpu_affinity);
  auto executors = pool.get_all_executor();
  std::vector<std::promise<cpu_set_t>> observations(executors.size());
  std::vector<std::future<cpu_set_t>> results;
  for (std::size_t i = 0; i < executors.size(); ++i) {
    results.push_back(observations[i].get_future());
    executors[i]->schedule([&observation = observations[i]] {
      cpu_set_t mask;
      CPU_ZERO(&mask);
      auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(1);
      // run() binds each worker after starting it.
      while (sched_getaffinity(0, sizeof(mask), &mask) == 0 &&
             CPU_COUNT(&mask) != 1 &&
             std::chrono::steady_clock::now() < deadline) {
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
      }
      observation.set_value(mask);
    });
  }

  std::thread runner([&pool] { pool.run(); });
  auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(5);
  bool workers_finished = true;
  for (auto& result : results) {
    if (result.wait_until(deadline) != std::future_status::ready) {
      workers_finished = false;
      break;
    }
  }
  pool.stop();
  runner.join();

  REQUIRE(workers_finished);
  for (std::size_t i = 0; i < results.size(); ++i) {
    CAPTURE(i);
    const auto mask = results[i].get();
    CHECK(CPU_COUNT(&mask) == 1);
    CHECK(CPU_ISSET(expected[i], &mask));
  }
}
}  // namespace

TEST_CASE("io_context_pool CPU affinity environment") {
  cpu_set_t inherited;
  CPU_ZERO(&inherited);
  REQUIRE(sched_getaffinity(0, sizeof(inherited), &inherited) == 0);
  std::vector<int> allowed;
  for (int cpu = 0; cpu < CPU_SETSIZE; ++cpu) {
    if (CPU_ISSET(cpu, &inherited)) {
      allowed.push_back(cpu);
    }
  }
  if (allowed.size() < 2) {
    MESSAGE("Affinity test needs at least two allowed CPUs.");
    return;
  }

  scoped_env list_env("YLT_IO_CONTEXT_CPU_LIST");
  scoped_env affinity_env("YLT_IO_CONTEXT_CPU_AFFINITY");
  const auto first = std::to_string(allowed[0]);
  const auto second = std::to_string(allowed[1]);
  auto check_list = [&](const char* list, bool affinity,
                        const std::vector<int>& expected) {
    CAPTURE(list == nullptr ? "(unset)" : list);
    list_env.set(list);
    check_worker_affinity(affinity, expected);
  };

  affinity_env.set("0");
  check_list(second.c_str(), false, {allowed[1]});
  check_list((second + "," + first).c_str(), false,
             {allowed[1], allowed[0], allowed[1]});
  check_list((" " + second + " - " + second + " ,\t" + first + " ").c_str(),
             false, {allowed[1], allowed[0]});
  for (std::size_t i = 1; i < allowed.size(); ++i) {
    if (allowed[i] == allowed[i - 1] + 1) {
      const auto range = std::to_string(allowed[i - 1]) + "-" +
                         std::to_string(allowed[i]);
      check_list(range.c_str(), false, {allowed[i - 1], allowed[i]});
      check_list((range + "," + second).c_str(), false,
                 {allowed[i - 1], allowed[i], allowed[1]});
      break;
    }
  }

  const std::vector<int> fallback{allowed[0], allowed[1]};
  affinity_env.set(nullptr);
  check_list(nullptr, true, fallback);
  check_list("", true, fallback);

  const auto limit = std::to_string(CPU_SETSIZE);
  const std::vector<std::string> invalid{
      " \t",
      "," + second,
      second + ",",
      second + ",," + first,
      second + " " + first,
      second + "x",
      "+" + second,
      "-" + second,
      second + "-",
      second + "-" + first,
      second + "," + limit,
      second + "-" + limit,
      second + ",9999999999999999999999999999999999"};
  for (const auto& list : invalid) {
    check_list(list.c_str(), true, fallback);
  }

  for (const char* enabled : {"1", "on", "true", "TRUE"}) {
    CAPTURE(enabled);
    affinity_env.set(enabled);
    check_list(nullptr, false, fallback);
  }
  check_list(second.c_str(), true, {allowed[1]});
}
#endif
