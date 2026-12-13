#pragma once

#include <servicelib/runtime/config/properties.hpp>
#include <initializer_list>
#include <string>
#include <string_view>
#include <unordered_map>

#include <userver/formats/yaml/value.hpp>

namespace servicelib::config {

namespace detail {

inline PropertyValue ParsePropertyValue(const userver::formats::yaml::Value& value) {
if(value.IsNull() || value.IsMissing()) return {};
  if(value.IsObject()) { PropertyValue::ObjectType values; for(auto it=value.begin();it!=value.end();++it) values.emplace(it.GetName(),ParsePropertyValue(*it)); return PropertyValue(std::move(values)); }
  if(value.IsArray()) { PropertyValue::ArrayType values; for(const auto& item:value) values.push_back(ParsePropertyValue(item)); return PropertyValue(std::move(values)); }
  if(value.IsBool()) return PropertyValue(value.As<bool>());
  if(value.IsInt64()) return PropertyValue(value.As<std::int64_t>());
  if(value.IsUInt64()) return PropertyValue(value.As<std::uint64_t>());
  if(value.IsDouble()) return PropertyValue(value.As<double>());
  return PropertyValue(value.As<std::string>());
}

template <typename T>
void ParseFunctionFields(const userver::formats::yaml::Value& value, T& result) {
  result.functionName = value["functionName"].template As<std::string>("");
  result.functionPackage = value["functionPackage"].template As<std::string>("");
  result.publicFunction = value["publicFunction"].template As<bool>(false);
  result.functionDescription = value["functionDescription"].template As<std::string>("");
  result.functionInitializerGroup = value["functionInitializerGroup"].template As<std::string>("");
  result.functionModule = value["functionModule"].template As<std::string>("");
}

// Captures every object key in `value` that isn't in `knownKeys` into
// `*properties`. Call this last in each type's Parse(), after every named
// field has been read — `knownKeys` must list exactly those fields' YAML
// keys, since C++ has no mapstructure-style reflection to infer them
// automatically. A no-op if `value` isn't an object (defensive only —
// Parse is never invoked on a non-object Value in practice).
inline void ParseRemainingProperties(const userver::formats::yaml::Value& value,
                                     std::initializer_list<std::string_view> knownKeys,
                                     PropertiesReader& properties) {
  if (!value.IsObject()) {
    return;
  }
  for (auto it = value.begin(); it != value.end(); ++it) {
    const std::string key = it.GetName();
    bool known = false;
    for (const auto& k : knownKeys) {
      if (k == key) {
        known = true;
        break;
      }
    }
    if (!known) {
      properties.Set(key, ParsePropertyValue(*it));
    }
  }
}

}  // namespace detail

}  // namespace servicelib::config
