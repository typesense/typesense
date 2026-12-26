#include <gtest/gtest.h>
#include "text_embedder_remote.h"

TEST(GCPEmbedderTest, ModelKeyUsesEffectiveTasks) {
    nlohmann::json config = {
        {"model_name", "gcp/gemini-embedding-001"},
        {"project_id", "test-project"},
        {"service_account", {{"client_email", "test@example.com"}}}
    };
    const auto defaults = GCPEmbedder::get_model_key(config, 768);
    EXPECT_NE(defaults, GCPEmbedder::get_model_key(config, 256));
    config["region"] = "us-west1";
    EXPECT_NE(defaults, GCPEmbedder::get_model_key(config, 768));
    config["region"] = "us-central1";
    config["query_task"] = "RETRIEVAL_QUERY";
    config["document_task"] = "RETRIEVAL_DOCUMENT";
    EXPECT_EQ(defaults, GCPEmbedder::get_model_key(config, 768));

    config["query_task"] = "SEMANTIC_SIMILARITY";
    EXPECT_NE(defaults, GCPEmbedder::get_model_key(config, 768));
    config["query_task"] = "";
    EXPECT_NE(defaults, GCPEmbedder::get_model_key(config, 768));

    config["query_task"] = "RETRIEVAL_QUERY";
    config["document_task"] = "";
    EXPECT_NE(defaults, GCPEmbedder::get_model_key(config, 768));
}

TEST(GCPEmbedderTest, ModelKeySeparatesCredentialsFromProject) {
    nlohmann::json config = {
        {"model_name", "gcp/gemini-embedding-001"},
        {"project_id", "domain:project"},
        {"client_secret", "demo"}
    };
    const auto key = GCPEmbedder::get_model_key(config);
    config["project_id"] = "domain";
    config["client_secret"] = "project:demo";
    EXPECT_NE(key, GCPEmbedder::get_model_key(config));
}

TEST(GCPEmbedderTest, QueryCacheFollowsRequestParameters) {
    const std::string model = "gcp/gemini-embedding-001";
    GCPEmbedder retrieval("project", model, "token", "refresh", "client", "secret", true, 768);
    GCPEmbedder semantic("project", model, "token", "refresh", "client", "secret", true, 768,
                         "RETRIEVAL_DOCUMENT", "SEMANTIC_SIMILARITY");
    GCPEmbedder no_task("project", model, "token", "refresh", "client", "secret", true, 768,
                        "RETRIEVAL_DOCUMENT", "");
    GCPEmbedder shorter("project", model, "token", "refresh", "client", "secret", true, 256);
    GCPEmbedder other_project("other", model, "token", "refresh", "client", "secret", true, 768);
    GCPEmbedder west("project", model, "token", "refresh", "client", "secret", true, 768,
                     "RETRIEVAL_DOCUMENT", "RETRIEVAL_QUERY", "us-west1");
    GCPEmbedder rotated("project", model, "new-token", "refresh", "client", "new-secret", true, 768);

    const auto key = retrieval.get_query_cache_key("same text");
    EXPECT_NE(key, semantic.get_query_cache_key("same text"));
    EXPECT_NE(key, no_task.get_query_cache_key("same text"));
    EXPECT_NE(key, shorter.get_query_cache_key("same text"));
    EXPECT_NE(key, other_project.get_query_cache_key("same text"));
    EXPECT_NE(key, west.get_query_cache_key("same text"));
    EXPECT_NE(key, retrieval.get_query_cache_key("different text"));
    EXPECT_EQ(key, rotated.get_query_cache_key("same text"));
}
