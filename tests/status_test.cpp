#include <string>

#include <userver/formats/json/serialize.hpp>
#include <userver/utest/utest.hpp>

#include <servicelib/runtime/status/status.hpp>
#include <servicelib/runtime/telemetry/userver/status.hpp>

#include "mockservice/config/config.hpp"

UTEST(Status, BuildsLiveTopologyDataAndGraphYaml) {
  const auto config = mockservice::config::MakeConfig();
  const servicelib::config::RuntimeConfig runtime(config);

  const auto data = userver::formats::json::FromString(
      servicelib::status::MakeNetworkDataJson(
          runtime, [](servicelib::config::LinkID link) {
            return static_cast<std::int64_t>(link.from * 100 + link.to);
          }));

  const auto input =
      runtime.GetStreamConfigByID(mockservice::config::kInputRequestId);
  ASSERT_TRUE(input.has_value());
  EXPECT_EQ(servicelib::status::StreamIconPath(runtime, *input),
            servicelib::status::kApiIcon);

  ASSERT_TRUE(data.HasMember("nodes"));
  ASSERT_TRUE(data.HasMember("edges"));
  ASSERT_FALSE(data["nodes"].IsEmpty());
  const auto image =
      data["nodes"][0]["image"]["unselected"].As<std::string>();
  const auto second_image =
      data["nodes"][1]["image"]["unselected"].As<std::string>();
  EXPECT_TRUE(image.starts_with("data:image/svg+xml;charset=utf-8,"));
  EXPECT_NE(image.find("%3Csvg"), std::string::npos);
  EXPECT_NE(image.find("rx=%2230%22"), std::string::npos);
  EXPECT_NE(second_image.find("rx=%2210%22"), std::string::npos);
  EXPECT_NE(image, second_image);

  const auto yaml = servicelib::status::MakeGraphYaml(runtime);
  EXPECT_NE(yaml.find("services:"), std::string::npos);
  EXPECT_NE(yaml.find("streams:"), std::string::npos);
  EXPECT_NE(yaml.find("pools:"), std::string::npos);
  EXPECT_NE(yaml.find("links:"), std::string::npos);
  EXPECT_NE(yaml.find("callSemantics: PriorityTaskPool"), std::string::npos);
  EXPECT_NE(yaml.find("poolName: \"PriorityTaskPool\""), std::string::npos);
  EXPECT_NE(yaml.find("IncomeService"), std::string::npos);
}

UTEST(Status, EmbedsTheSameBrowserAssetsAsOtherRuntimes) {
  EXPECT_GT(servicelib::status::web::kStatusHtml.size(), 1000);
  EXPECT_NE(servicelib::status::web::kStatusHtml.find("new vis.DataSet"),
            std::string_view::npos);
  EXPECT_NE(servicelib::status::web::kStatusHtml.find(
                "window.setTimeout(refreshNetwork, 1000)"),
            std::string_view::npos);
  EXPECT_GT(servicelib::status::web::kVisJavaScript.size(), 100000);
  EXPECT_GT(servicelib::status::web::kVisCss.size(), 10000);
}

UTEST(Status, KeepsDistinctConfigNodesThatShareAnExecutionTopologyId) {
  servicelib::StatusTopologyPrinter topology;
  const servicelib::TopologyNode source{42, 73, "source", "Input"};
  const servicelib::TopologyNode target{42, 75, "target", "Output"};

  topology.printLink(source, target);

  ASSERT_EQ(topology.nodes.size(), 2);
  ASSERT_EQ(topology.edges.size(), 1);
  EXPECT_EQ(topology.edges.front().from.configId, 73);
  EXPECT_EQ(topology.edges.front().to.configId, 75);
}

UTEST(Status, UsesProcessIconForSubStream) {
  EXPECT_EQ(servicelib::status::IconPath(
                servicelib::api::TransformationType::kSubStream),
            servicelib::status::IconPath(
                servicelib::api::TransformationType::kProcess));
}


UTEST(Status, UsesAuthoredProcessVisualStyle) {
  const auto config = mockservice::config::MakeConfig();
  const servicelib::config::RuntimeConfig runtime(config);
  servicelib::config::ProcessStreamConfig process;
  const servicelib::config::StreamConfigRef ref(process);
  EXPECT_EQ(servicelib::status::StreamIconPath(runtime, ref),
            servicelib::status::IconPath(servicelib::api::TransformationType::kProcess));
  process.visualStyle = servicelib::api::VisualStyle::kVerify;
  EXPECT_EQ(servicelib::status::StreamIconPath(runtime, ref),
            "M23,12L20.56,9.22L20.9,5.54L17.29,4.72L15.4,1.54L12,3L8.6,1.54L6.71,4.72L3.1,5.53L3.44,9.21L1,12L3.44,14.78L3.1,18.47L6.71,19.29L8.6,22.47L12,21L15.4,22.46L17.29,19.28L20.9,18.46L20.56,14.78L23,12M10,17L6,13L7.41,11.59L10,14.17L16.59,7.58L18,9L10,17Z");
  process.visualStyle = servicelib::api::VisualStyle::kAuthorize;
  EXPECT_NE(servicelib::status::StreamIconPath(runtime, ref),
            servicelib::status::ProcessVisualIcon(servicelib::api::VisualStyle::kVerify));
}
