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

namespace tenzir::plugins::to_file {
namespace {

struct ToFileArgs : ToObjectStoreArgs {
  Option<location> append;
};

template <class Input>
class ToFileOperator final : public ToObjectStoreOperator<Input> {
public:
  explicit ToFileOperator(ToFileArgs args)
    : ToObjectStoreOperator<Input>{static_cast<ToObjectStoreArgs&>(args)},
      args_{std::move(args)} {
  }

protected:
  auto resolve_url(OpCtx& ctx) -> Task<failure_or<std::string>> override {
    return detail::resolve_local_file_path(args_.url, ctx);
  }

  auto open_target(std::string const& path, diagnostic_handler&)
    -> Task<failure_or<SinkTarget>> override {
    co_return SinkTarget{LocalSinkTarget{
      .path = path,
      .append = args_.append.is_some(),
    }};
  }

private:
  ToFileArgs args_;
};

class ToFilePlugin final : public OperatorPlugin {
public:
  auto name() const -> std::string override {
    return "to_file";
  }

  auto describe() const -> Description override {
    auto d = Describer<ToFileArgs, ToFileOperator<table_slice>,
                       ToFileOperator<nova::Events>>{};
    ToObjectStoreArgs::describe_to(d);
    d.named("append", &ToFileArgs::append);
    return d.invariant_order_filter();
  }
};

} // namespace
} // namespace tenzir::plugins::to_file

TENZIR_REGISTER_PLUGIN(tenzir::plugins::to_file::ToFilePlugin)
