// Native interface coverage only; HTTP behavior is tested separately.
#include <servicelib/dataquery/s3/operations.hpp>
#include <servicelib/dataquery/s3/connector.hpp>
#include <userver/s3api/authenticators/signature_v4.hpp>

namespace {
using namespace servicelib;
namespace s3 = dataquery::s3;
struct Get {
  s3::GetObjectRequest buildRequest(MessageContext, auto&, int&, const int&) {
    return {"key", std::nullopt, {}};
  }
  void handleResult(MessageContext ctx, auto& sc, int&, const s3::GetObjectResult& result) { sc.collect(ctx, result.body); }
};
struct Put {
  s3::PutObjectRequest buildRequest(MessageContext, auto&, int&, const int&) {
    return {"key", "body", std::nullopt, "text/plain", std::nullopt, std::nullopt};
  }
  void handleResult(MessageContext ctx, auto& sc, int&, const std::string& result) { sc.collect(ctx, result); }
};
struct Delete {
  s3::DeleteObjectRequest buildRequest(MessageContext, auto&, int&, const int&) { return {"key"}; }
  void handleResult(MessageContext ctx, auto& sc, int&, const s3::DeleteObjectResult&) { sc.collect(ctx, "deleted"); }
};
struct List {
  s3::ListObjectsRequest buildRequest(MessageContext, auto&, int&, const int&) {
    return {"prefix/", "", 100};
  }
  void handlePage(MessageContext ctx, auto& sc, int&, const std::string& xml) { sc.collect(ctx, xml); }
};
struct Head {
  s3::HeadObjectRequest buildRequest(MessageContext, auto&, int&, const int&) {
    return {"key", std::nullopt};
  }
  void handleResult(MessageContext ctx, auto& sc, int&, const userver::clients::http::Response& result) {
    sc.collect(ctx, std::to_string(static_cast<int>(result.status_code())));
  }
};
[[maybe_unused]] void instantiateHead(std::shared_ptr<s3::Connector> connector,
    MessageContext ctx, dataquery::StreamContext<int, std::string>& sc) {
  int state = 0; Head handler;
  s3::HeadObject(std::move(connector), "bucket").execute(ctx, sc, state, 1, handler);
}
[[maybe_unused]] void instantiate(userver::s3api::ClientPtr client, MessageContext ctx,
                                  dataquery::StreamContext<int, std::string>& sc) {
  int state = 0;
  Get get; Put put; Delete remove; List list;
  s3::GetObject(client).execute(ctx, sc, state, 1, get);
  s3::PutObject(client).execute(ctx, sc, state, 1, put);
  s3::DeleteObject(client).execute(ctx, sc, state, 1, remove);
  s3::ListObjects(client).execute(ctx, sc, state, 1, list);
}
[[maybe_unused]] userver::s3api::ClientPtr createClient(
    userver::clients::http::Client& http,
    userver::s3api::authenticators::AuthenticatorPtr authenticator,
    MessageContext context) {
  s3::Connector connector(context, http, "objects.example.test",
      userver::s3api::S3ConnectionType::kHttps, std::move(authenticator),
      std::chrono::milliseconds(1000));
  return connector.makeClient(context, "query-bucket");
}

// Credentials are supplied by the application maker, never embedded in a
// generated config or resolved through an invented AWS provider chain.
[[maybe_unused]] std::shared_ptr<s3::Connector> createV4Connector(
    userver::clients::http::Client& http, MessageContext context,
    std::string accessKey, userver::s3api::Secret secretKey,
    std::string region) {
  config::S3UserverDataConnectorConfig settings;
  settings.address = "https://objects.example.test";
  settings.region = std::move(region);
  settings.operationTimeoutMs = 1000;
  return s3::makeConnector(context, http, settings,
                           std::move(accessKey), std::move(secretKey));
}

}
