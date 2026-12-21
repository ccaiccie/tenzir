//
//  ▀▀█▀▀ █▀▀▀ █▄  █ ▀▀▀█▀ ▀█▀ █▀▀▄
//    █   █▀▀  █ ▀▄█  ▄▀    █  █▀▀▄
//    ▀   ▀▀▀▀ ▀   ▀ ▀▀▀▀▀ ▀▀▀ ▀  ▀
//
// SPDX-FileCopyrightText: (c) 2026 The Tenzir Contributors
// SPDX-License-Identifier: Apache-2.0

#include <tenzir/detail/local_file_path.hpp>
#include <tenzir/object_store_operator.hpp>
#include <tenzir/operator_plugin.hpp>
#include <tenzir/plugin/register.hpp>

namespace tenzir::plugins::from_file {

namespace {

struct FromFileArgs : FromObjectStoreArgs {
  Option<location> mmap;
};

template <class Output>
class FromFileOperator final : public FromObjectStoreOperator<Output> {
public:
  explicit FromFileOperator(FromFileArgs args)
    : FromObjectStoreOperator<Output>{static_cast<FromObjectStoreArgs&>(args)},
      args_{std::move(args)} {
  }

protected:
  auto open_target(OpCtx& ctx) -> Task<failure_or<SourceTarget>> override {
    CO_TRY(auto expanded,
           co_await detail::resolve_local_file_path(args_.url, ctx));
    co_return SourceTarget{LocalSourceTarget{
      .path = std::move(expanded),
      .mmap = args_.mmap.is_some(),
    }};
  }

private:
  FromFileArgs args_;
};

class FromFilePlugin final : public OperatorPlugin {
public:
  auto name() const -> std::string override {
    return "from_file";
  }

  auto describe() const -> Description override {
    auto d = Describer<FromFileArgs, FromFileOperator<table_slice>,
                       FromFileOperator<nova::Events>>{};
    auto pipe_arg = FromObjectStoreArgs::describe_to(d);
    d.named("mmap", &FromFileArgs::mmap);
    d.parallelizable();
    FromObjectStoreArgs::register_spawner<FromFileOperator>(d, pipe_arg);
    return d.without_optimize();
  }
};

} // namespace

} // namespace tenzir::plugins::from_file

TENZIR_REGISTER_PLUGIN(tenzir::plugins::from_file::FromFilePlugin)
