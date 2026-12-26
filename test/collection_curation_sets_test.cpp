#include <gtest/gtest.h>
#include <string>
#include <vector>
#include <fstream>
#include <collection_manager.h>
#include "collection.h"
#include "curation_index_manager.h"
#include "test_tmp_path.h"

class CollectionCurationSetsTest : public ::testing::Test {
protected:
    Store *store;
    CollectionManager & collectionManager = CollectionManager::get_instance();
    CurationIndexManager & ovManager = CurationIndexManager::get_instance();
    std::atomic<bool> quit = false;
    Collection *coll;

    void setupCollection() {
        std::string state_dir_path = test_tmp_path("/collection_curation_sets");
        system(("rm -rf "+state_dir_path+" && mkdir -p "+state_dir_path).c_str());

        store = new Store(state_dir_path);
        collectionManager.init(store, 1.0, "auth_key", quit);
        collectionManager.load(8, 1000);

        std::vector<field> fields = {
            field("title", field_types::STRING, false),
            field("points", field_types::INT32, false)
        };

        coll = collectionManager.get_collection("coll_osets").get();
        if(coll == nullptr) {
            coll = collectionManager.create_collection("coll_osets", 2, fields, "points").get();
        }

        ovManager.init_store(store);
        auto upsert_set = nlohmann::json::array({
            nlohmann::json{{"id", "ov-1"}, {"rule", {{"query", "titanic"}, {"match", curation_t::MATCH_EXACT}}}, {"includes", {{{"id", "1"}, {"position", 1}}}}}
        });
        ovManager.upsert_curation_set("ovs1", upsert_set);

        coll->set_curation_sets({"ovs1"});

        // add docs
        coll->add(R"({"id":"1","title":"A romantic movie","points":10})");
        coll->add(R"({"id":"2","title":"A sci-fi movie","points":20})");
    }

    virtual void SetUp() { setupCollection(); }
    virtual void TearDown() {
        collectionManager.drop_collection("coll_osets");
        collectionManager.dispose();
        delete store;
    }
};

TEST_F(CollectionCurationSetsTest, CurationSetsApplied) {
    auto res = coll->search("titanic", {"title"}, "", {}, {}, {0}, 10);
    ASSERT_TRUE(res.ok());
    auto json = res.get();
    ASSERT_GE(json["hits"].size(), 1);
    ASSERT_EQ("1", json["hits"][0]["document"]["id"].get<std::string>());
}



TEST_F(CollectionCurationSetsTest, CurationRuleWithTokenSeparator) {
    // Regression: a rule query containing "-" must still match when the
    // collection tokenizes on "-" (token_separators) or indexes it
    // (symbols_to_index); the rule was previously normalized with defaults.
    std::vector<field> fields = {
        field("name", field_types::STRING, false),
        field("price", field_types::INT32, false)
    };

    auto upsert_set = nlohmann::json::array({
        nlohmann::json{{"id", "r1"}, {"rule", {{"query", "non-stick"}, {"match", curation_t::MATCH_EXACT}}},
                       {"excludes", {{{"id", "2"}}}}}
    });
    ovManager.upsert_curation_set("ovs_dash", upsert_set);

    for(const auto& config : {std::pair<std::string, std::vector<std::string>>{"coll_dash_sep", {}},
                              {"coll_dash_sym", {"-"}}}) {
        const bool use_symbols = !config.second.empty();
        auto coll_op = collectionManager.create_collection(
            config.first, 2, fields, "price", static_cast<uint64_t>(std::time(nullptr)), "",
            use_symbols ? std::vector<std::string>{"-"} : std::vector<std::string>{},
            use_symbols ? std::vector<std::string>{} : std::vector<std::string>{"-"});
        ASSERT_TRUE(coll_op.ok()) << coll_op.error();
        auto* dash_coll = coll_op.get();
        dash_coll->set_curation_sets({"ovs_dash"});
        dash_coll->add(R"({"id":"1","name":"non-stick pan","price":10})");
        dash_coll->add(R"({"id":"2","name":"non-stick pot","price":20})");

        auto res = dash_coll->search("non-stick", {"name"}, "", {}, {}, {0}, 10);
        ASSERT_TRUE(res.ok()) << res.error();
        auto json = res.get();
        ASSERT_EQ(1, json["hits"].size()) << config.first;
        ASSERT_EQ("1", json["hits"][0]["document"]["id"].get<std::string>());

        collectionManager.drop_collection(config.first);
    }
}
