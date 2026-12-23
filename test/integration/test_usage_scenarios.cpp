#include <gtest/gtest.h>

#include <filesystem>
#include <fstream>
#include <string>
#include <thread>
#include <unistd.h>

#include <rapidjson/document.h>

#include "usage_scenarios.hpp"

TEST(UsageScenariosTest, E01RunsOfflineWithLateUsageAndVariants)
{
    const auto result = takt::usage_demo::runUsageScenario("e01");
    ASSERT_TRUE(result.ok) << result.error << " " << result.detailJson;
    EXPECT_NE(std::string::npos, result.detailJson.find("\"scenario\":\"e01\""));
    EXPECT_NE(std::string::npos, result.detailJson.find("\"known_total\":1500"));
    EXPECT_NE(std::string::npos, result.detailJson.find("\"known_total\":2000"));
    EXPECT_NE(std::string::npos, result.detailJson.find("\"total\":600"));
    EXPECT_NE(std::string::npos, result.detailJson.find("\"shuffled_usage\""));
    EXPECT_NE(std::string::npos, result.detailJson.find("\"same_event_conflict\""));
    EXPECT_NE(std::string::npos, result.detailJson.find("\"old_executor_no_usage\""));
    EXPECT_NE(std::string::npos, result.detailJson.find("\"status\":200"));

    rapidjson::Document detail;
    detail.Parse(result.detailJson.c_str(), result.detailJson.size());
    ASSERT_FALSE(detail.HasParseError());
    rapidjson::Document analysis;
    analysis.Parse(detail["outputs"]["analysis"].GetString(),
                   detail["outputs"]["analysis"].GetStringLength());
    ASSERT_FALSE(analysis.HasParseError());
    EXPECT_STREQ("C1", analysis["initial"]["decision"].GetString());
    EXPECT_EQ(25, analysis["initial"]["ratio"].GetInt64());
    EXPECT_STREQ("E1", analysis["initial"]["sources"][0].GetString());
    EXPECT_STREQ("E2", analysis["initial"]["sources"][1].GetString());
    EXPECT_TRUE(analysis["initial"]["meets_threshold"].GetBool());
    EXPECT_STREQ("C2", analysis["current"]["decision"].GetString());
    EXPECT_EQ(8, analysis["current"]["ratio"].GetInt64());
    EXPECT_STREQ("E1", analysis["current"]["sources"][0].GetString());
    EXPECT_STREQ("E3", analysis["current"]["sources"][1].GetString());
    EXPECT_FALSE(analysis["current"]["meets_threshold"].GetBool());
    EXPECT_STREQ("remove_tag", analysis["current"]["action"].GetString());
    rapidjson::Document audit;
    audit.Parse(detail["outputs"]["audit"].GetString(),
                detail["outputs"]["audit"].GetStringLength());
    ASSERT_FALSE(audit.HasParseError());
    ASSERT_EQ(2u, audit["checks"].Size());
    EXPECT_EQ(8, audit["checks"][1]["ratio"].GetInt64());
    EXPECT_FALSE(audit["checks"][1]["meets_threshold"].GetBool());

    // Changing the threshold changes the derived output, not a constant flag.
    rapidjson::Document variantAnalysis;
    variantAnalysis.Parse(
        detail["variants"]["w17_threshold_variant"]["outputs"]["analysis"].GetString(),
        detail["variants"]["w17_threshold_variant"]["outputs"]["analysis"].GetStringLength());
    ASSERT_FALSE(variantAnalysis.HasParseError());
    EXPECT_EQ(8, variantAnalysis["current"]["ratio"].GetInt64());
    EXPECT_TRUE(variantAnalysis["current"]["meets_threshold"].GetBool());
    EXPECT_STREQ("keep_tag", variantAnalysis["current"]["action"].GetString());
}

TEST(UsageScenariosTest, RefusesExistingRootAndPreservesContents)
{
    const std::string root = "/tmp/takt_usage_sentinel_"
        + std::to_string(static_cast<long long>(getpid()));
    std::filesystem::remove_all(root);
    std::filesystem::create_directories(root + "/main");
    {
        std::ofstream sentinel(root + "/main/sentinel.txt");
        sentinel << "keep-me";
    }
    const auto first = takt::usage_demo::runUsageScenario("e01", root);
    EXPECT_FALSE(first.ok);
    EXPECT_NE(std::string::npos, first.error.find("refusing"));
    EXPECT_TRUE(std::filesystem::exists(root + "/main/sentinel.txt"));
    EXPECT_EQ("keep-me", [&] {
        std::ifstream input(root + "/main/sentinel.txt");
        return std::string((std::istreambuf_iterator<char>(input)),
                           std::istreambuf_iterator<char>());
    }());
    const auto second = takt::usage_demo::runUsageScenario("e02", root);
    EXPECT_FALSE(second.ok);
    EXPECT_TRUE(std::filesystem::exists(root + "/main/sentinel.txt"));
    std::filesystem::remove_all(root);
}

TEST(UsageScenariosTest, ConcurrentRunsUseExclusiveDirectories)
{
    takt::usage_demo::ScenarioResult first;
    takt::usage_demo::ScenarioResult second;
    std::thread a([&] { first = takt::usage_demo::runUsageScenario("e01"); });
    std::thread b([&] { second = takt::usage_demo::runUsageScenario("e02"); });
    a.join();
    b.join();
    ASSERT_TRUE(first.ok) << first.error;
    ASSERT_TRUE(second.ok) << second.error;
    rapidjson::Document firstDetail;
    rapidjson::Document secondDetail;
    firstDetail.Parse(first.detailJson.c_str(), first.detailJson.size());
    secondDetail.Parse(second.detailJson.c_str(), second.detailJson.size());
    ASSERT_FALSE(firstDetail.HasParseError());
    ASSERT_FALSE(secondDetail.HasParseError());
    EXPECT_STRNE(firstDetail["flow_id"].GetString(),
                 secondDetail["flow_id"].GetString());
}

TEST(UsageScenariosTest, E02ReusesExecutionAndAccountingWithDifferentJudge)
{
    const auto result = takt::usage_demo::runUsageScenario("e02");
    ASSERT_TRUE(result.ok) << result.error << " " << result.detailJson;
    rapidjson::Document detail;
    detail.Parse(result.detailJson.c_str(), result.detailJson.size());
    ASSERT_FALSE(detail.HasParseError());
    EXPECT_STREQ("e02", detail["scenario"].GetString());
    rapidjson::Document analysis;
    analysis.Parse(detail["outputs"]["analysis"].GetString(),
                   detail["outputs"]["analysis"].GetStringLength());
    ASSERT_FALSE(analysis.HasParseError());
    ASSERT_EQ(1u, analysis["current"].Size());
    EXPECT_STREQ("A", analysis["current"][0].GetString());
    ASSERT_EQ(2u, analysis["historical"].Size());
    EXPECT_STREQ("A", analysis["historical"][0].GetString());
    EXPECT_STREQ("B", analysis["historical"][1].GetString());
    const auto& summary = detail["final_usage"]["summary"];
    EXPECT_EQ(2000, summary["known_total"].GetInt64());
    EXPECT_EQ(3, summary["attempt_count"].GetInt());
    EXPECT_EQ(1500, detail["initial_usage"]["summary"]["known_total"].GetInt());
}
