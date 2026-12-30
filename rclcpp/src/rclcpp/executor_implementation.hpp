// Copyright 2026 nev
// Licensed under the Apache License, Version 2.0 (the "License"); you may not use this file
// except in compliance with the License. You may obtain a copy of the License at
// http://www.apache.org/licenses/LICENSE-2.0 Unless required by applicable law or agreed to in
// writing, software distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the License for the
// specific language governing permissions and limitations under the License.

#ifndef RCLCPP__EXECUTOR_IMPLEMENTATION_HPP_
#define RCLCPP__EXECUTOR_IMPLEMENTATION_HPP_

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <cstring>
#include <deque>
#include <list>
#include <memory>
#include <utility>
#include <variant>
#include <vector>

#include "rclcpp/executor.hpp"

namespace rclcpp
{
class ExecutorCore
{
public:
  ExecutorCore(Executor & owner, size_t threads);
  ~ExecutorCore();
  void sync();
  void spin();
  void cancel();
  void spin_once(std::chrono::nanoseconds timeout);
  void end_round();
  void drain(std::chrono::nanoseconds duration, bool exhaustive);
  void configure(bool yield_before_execute, std::chrono::nanoseconds timeout);

private:
  struct Impl;
  std::unique_ptr<Impl> impl_;
};

inline bool executor_core_requested()
{
  const char * value = std::getenv("ROS_EXECUTOR_CORE");
  return value && std::strcmp(value, "1") == 0;
}

class ExecutorImplementation
{
public:
  std::unique_ptr<ExecutorCore> core;

  using BlockedEntity = std::variant<
    rclcpp::TimerBase::WeakPtr,
    rclcpp::SubscriptionBase::WeakPtr,
    rclcpp::ServiceBase::WeakPtr,
    rclcpp::ClientBase::WeakPtr,
    rclcpp::Waitable::WeakPtr>;

  struct BlockedGroup
  {
    rclcpp::CallbackGroup::WeakPtr callback_group;
    /// Never empty, oldest first.
    std::deque<BlockedEntity> entities;
  };

  /// Return true if the entity can be executed now, otherwise remember it as blocked.
  template<typename EntityT>
  bool
  take_or_block(
    const std::shared_ptr<EntityT> & entity,
    const rclcpp::CallbackGroup::SharedPtr & callback_group)
  {
    auto group = std::find_if(
      blocked_groups.begin(), blocked_groups.end(),
      [&callback_group](const BlockedGroup & blocked) {
        return same_owner(blocked.callback_group, callback_group);
      });
    if (group == blocked_groups.end()) {
      if (callback_group->can_be_taken_from()) {
        return true;
      }
      blocked_groups.push_back({callback_group, {std::weak_ptr<EntityT>(entity)}});
      return false;
    }
    auto is_entity = [&entity](const BlockedEntity & blocked) {
        auto weak = std::get_if<std::weak_ptr<EntityT>>(&blocked);
        // Different entities can have the same owner.
        return weak && same_owner(*weak, entity) && weak->lock() == entity;
      };
    auto & entities = group->entities;
    // An entity of the same group that was blocked earlier goes first.
    if (callback_group->can_be_taken_from() && is_entity(entities.front())) {
      entities.pop_front();
      if (entities.empty()) {
        blocked_groups.erase(group);
      }
      return true;
    }
    if (std::none_of(entities.begin(), entities.end(), is_entity)) {
      entities.push_back(std::weak_ptr<EntityT>(entity));
    }
    return false;
  }

  /// Get the oldest blocked entity of a callback group that can be taken from again.
  bool
  get_next_blocked(rclcpp::AnyExecutable & any_executable)
  {
    for (auto group = blocked_groups.begin(); group != blocked_groups.end(); ) {
      auto callback_group = group->callback_group.lock();
      if (!callback_group) {
        group = blocked_groups.erase(group);
        continue;
      }
      if (!callback_group->can_be_taken_from()) {
        ++group;
        continue;
      }
      bool found = false;
      while (!found && !group->entities.empty()) {
        found = std::visit(
          [&any_executable, &callback_group](const auto & weak) {
            return set_executable(any_executable, weak.lock(), *callback_group);
          }, group->entities.front());
        group->entities.pop_front();
      }
      if (group->entities.empty()) {
        group = blocked_groups.erase(group);
      }
      if (found) {
        any_executable.callback_group = callback_group;
        return true;
      }
    }
    return false;
  }

  /// Forget the blocked entities of callback groups that are not in the given groups.
  void
  keep_only(const std::vector<rclcpp::CallbackGroup::WeakPtr> & callback_groups)
  {
    blocked_groups.remove_if(
      [&callback_groups](const BlockedGroup & blocked) {
        return std::none_of(
          callback_groups.begin(), callback_groups.end(),
          [&blocked](const rclcpp::CallbackGroup::WeakPtr & callback_group) {
            return same_owner(blocked.callback_group, callback_group);
          });
      });
  }

private:
  template<typename T, typename U>
  static bool
  same_owner(const T & lhs, const U & rhs)
  {
    std::owner_less<> less;
    return !less(lhs, rhs) && !less(rhs, lhs);
  }

  static bool
  set_executable(
    rclcpp::AnyExecutable & any_executable, rclcpp::TimerBase::SharedPtr timer,
    const rclcpp::CallbackGroup &)
  {
    if (!timer || !timer->is_ready()) {
      return false;
    }
    any_executable.data = timer->call();
    if (!any_executable.data) {
      // The timer was canceled or reset in the meantime.
      return false;
    }
    any_executable.timer = std::move(timer);
    return true;
  }

  static bool
  set_executable(
    rclcpp::AnyExecutable & any_executable, rclcpp::SubscriptionBase::SharedPtr subscription,
    const rclcpp::CallbackGroup &)
  {
    any_executable.subscription = std::move(subscription);
    return any_executable.subscription != nullptr;
  }

  static bool
  set_executable(
    rclcpp::AnyExecutable & any_executable, rclcpp::ServiceBase::SharedPtr service,
    const rclcpp::CallbackGroup &)
  {
    any_executable.service = std::move(service);
    return any_executable.service != nullptr;
  }

  static bool
  set_executable(
    rclcpp::AnyExecutable & any_executable, rclcpp::ClientBase::SharedPtr client,
    const rclcpp::CallbackGroup &)
  {
    any_executable.client = std::move(client);
    return any_executable.client != nullptr;
  }

  static bool
  set_executable(
    rclcpp::AnyExecutable & any_executable, rclcpp::Waitable::SharedPtr waitable,
    const rclcpp::CallbackGroup & callback_group)
  {
    // A waitable can be removed from its callback group without being destroyed.
    auto is_waitable = [&waitable](const rclcpp::Waitable::SharedPtr & other) {
        return other == waitable;
      };
    if (!waitable || !callback_group.find_waitable_ptrs_if(is_waitable)) {
      return false;
    }
    any_executable.data = waitable->take_data();
    any_executable.waitable = std::move(waitable);
    return true;
  }

  /// Callback groups with ready entities that were skipped because the group was in use.
  std::list<BlockedGroup> blocked_groups;
};
}  // namespace rclcpp
#endif  // RCLCPP__EXECUTOR_IMPLEMENTATION_HPP_
