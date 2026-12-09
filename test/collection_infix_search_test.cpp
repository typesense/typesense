#include <gtest/gtest.h>
#include <string>
#include <vector>
#include <fstream>
#include <algorithm>
#include <collection_manager.h>
#include "collection.h"
#include "test_tmp_path.h"

class CollectionInfixSearchTest : public ::testing::Test {
protected:
    Store *store;
    CollectionManager & collectionManager = CollectionManager::get_instance();
    std::atomic<bool> quit = false;

    std::vector<std::string> query_fields;
    std::vector<sort_by> sort_fields;

    void setupCollection() {
        std::string state_dir_path = test_tmp_path("/collection_infix");
        LOG(INFO) << "Truncating and creating: " << state_dir_path;
        system(("rm -rf "+state_dir_path+" && mkdir -p "+state_dir_path).c_str());

        store = new Store(state_dir_path);
        collectionManager.init(store, 1.0, "auth_key", quit);
        collectionManager.load(8, 1000);
    }

    virtual void SetUp() {
        setupCollection();
    }

    virtual void TearDown() {
        collectionManager.dispose();
        delete store;
    }
};

TEST_F(CollectionInfixSearchTest, InfixBasics) {
    std::vector<field> fields = {field("title", field_types::STRING, false, false, true, "", -1, 1),
                                 field("points", field_types::INT32, false),
                                 field("non_infix", field_types::STRING, true)};

    Collection* coll1 = collectionManager.create_collection("coll1", 1, fields, "points").get();

    nlohmann::json doc;
    doc["id"] = "0";
    doc["title"] = "GH100037IN8900X";
    doc["points"] = 100;
    doc["non_infix"] = "foobar";
    ASSERT_TRUE(coll1->add(doc.dump()).ok());

    auto response = coll1->search("bar",
                                 {"non_infix"}, "", {}, {}, {0}, 3, 1, FREQUENCY, {true}, 5,
                                 spp::sparse_hash_set<std::string>(),
                                 spp::sparse_hash_set<std::string>(), 10, "", 30, 4, "title", 20, {}, {}, {}, 0,
                                 "<mark>", "</mark>", {}, 1000, true, false, true, "", false, 6000 * 1000, 4, 7, fallback,
                                 4, {always});
    ASSERT_FALSE(response.ok());
    ASSERT_EQ("Could not find `non_infix` in the infix index."
              " Make sure to enable infix search by specifying `infix: true` in the schema.", response.error());

    auto results = coll1->search("100037",
                                 {"title"}, "", {}, {}, {0}, 3, 1, FREQUENCY, {true}, 5,
                                 spp::sparse_hash_set<std::string>(),
                                 spp::sparse_hash_set<std::string>(), 10, "", 30, 4, "title", 20, {}, {}, {}, 0,
                                 "<mark>", "</mark>", {}, 1000, true, false, true, "", false, 6000 * 1000, 4, 7, fallback,
                                 4, {always}).get();

    ASSERT_EQ(1, results["found"].get<size_t>());
    ASSERT_EQ(1, results["hits"].size());
    ASSERT_STREQ("0", results["hits"][0]["document"]["id"].get<std::string>().c_str());

    ASSERT_EQ(1, results["hits"][0]["highlights"].size());
    ASSERT_EQ("title", results["hits"][0]["highlights"][0]["field"].get<std::string>());
    ASSERT_EQ("<mark>GH100037IN8900X</mark>", results["hits"][0]["highlights"][0]["snippet"].get<std::string>());
    ASSERT_EQ("<mark>GH100037IN8900X</mark>", results["hits"][0]["highlights"][0]["value"].get<std::string>());

    // verify off behavior

    results = coll1->search("100037",
                            {"title"}, "", {}, {}, {0}, 3, 1, FREQUENCY, {true}, 5,
                            spp::sparse_hash_set<std::string>(),
                            spp::sparse_hash_set<std::string>(), 10, "", 30, 4, "title", 20, {}, {}, {}, 0,
                            "<mark>", "</mark>", {}, 1000, true, false, true, "", false, 6000 * 1000, 4, 7, fallback,
                            4, {off}).get();

    ASSERT_EQ(0, results["found"].get<size_t>());
    ASSERT_EQ(0, results["hits"].size());

    // when fallback is used, only the prefix result is returned

    doc["id"] = "1";
    doc["title"] = "100037SG7120X";
    doc["points"] = 100;
    ASSERT_TRUE(coll1->add(doc.dump()).ok());

    results = coll1->search("100037",
                            {"title"}, "", {}, {}, {0}, 3, 1, FREQUENCY, {true}, 5,
                            spp::sparse_hash_set<std::string>(),
                            spp::sparse_hash_set<std::string>(), 10, "", 30, 4, "title", 20, {}, {}, {}, 0,
                            "<mark>", "</mark>", {}, 1000, true, false, true, "", false, 6000 * 1000, 4, 7, fallback,
                            4, {fallback}).get();

    ASSERT_EQ(1, results["found"].get<size_t>());
    ASSERT_EQ(1, results["hits"].size());
    ASSERT_STREQ("1", results["hits"][0]["document"]["id"].get<std::string>().c_str());

    // always behavior: both prefix and infix matches are returned but ranked below prefix match

    results = coll1->search("100037",
                            {"title"}, "", {}, {}, {0}, 3, 1, FREQUENCY, {true}, 5,
                            spp::sparse_hash_set<std::string>(),
                            spp::sparse_hash_set<std::string>(), 10, "", 30, 4, "title", 20, {}, {}, {}, 0,
                            "<mark>", "</mark>", {}, 1000, true, false, true, "", false, 6000 * 1000, 4, 7, fallback,
                            4, {always}).get();

    ASSERT_EQ(2, results["found"].get<size_t>());
    ASSERT_EQ(2, results["hits"].size());
    ASSERT_STREQ("1", results["hits"][0]["document"]["id"].get<std::string>().c_str());
    ASSERT_STREQ("0", results["hits"][1]["document"]["id"].get<std::string>().c_str());

    ASSERT_TRUE(results["hits"][0]["text_match"].get<size_t>() > results["hits"][1]["text_match"].get<size_t>());

    collectionManager.drop_collection("coll1");
}

TEST_F(CollectionInfixSearchTest, InfixOnArray) {
    std::vector<field> fields = {field("model_numbers", field_types::STRING_ARRAY, false, false, true, "", -1, 1),
                                 field("points", field_types::INT32, false),};

    Collection* coll1 = collectionManager.create_collection("coll1", 1, fields, "points").get();

    nlohmann::json doc;
    doc["id"] = "0";
    doc["model_numbers"] = {"GH100037IN8900X", "GH100047IN8900X", "GH100057IN8900X"};
    doc["points"] = 100;
    ASSERT_TRUE(coll1->add(doc.dump()).ok());

    auto results = coll1->search("47in",
                                 {"model_numbers"}, "", {}, {}, {0}, 3, 1, FREQUENCY, {true}, 5,
                                 spp::sparse_hash_set<std::string>(),
                                 spp::sparse_hash_set<std::string>(), 10, "", 30, 4, "model_numbers", 20, {}, {}, {}, 0,
                                 "<mark>", "</mark>", {}, 1000, true, false, true, "", false, 6000 * 1000, 4, 7, fallback,
                                 4, {always}).get();

    ASSERT_EQ(1, results["found"].get<size_t>());
    ASSERT_EQ(1, results["hits"].size());
    ASSERT_STREQ("0", results["hits"][0]["document"]["id"].get<std::string>().c_str());

    ASSERT_EQ(1, results["hits"][0]["highlights"].size());
    ASSERT_EQ("model_numbers", results["hits"][0]["highlights"][0]["field"].get<std::string>());
    ASSERT_EQ("<mark>GH100047IN8900X</mark>", results["hits"][0]["highlights"][0]["snippets"][0].get<std::string>());
    ASSERT_EQ("<mark>GH100047IN8900X</mark>", results["hits"][0]["highlights"][0]["values"][0].get<std::string>());

    collectionManager.drop_collection("coll1");
}

TEST_F(CollectionInfixSearchTest, InfixNoMatchButRegularHighlight) {
    std::vector<field> fields = {field("title", field_types::STRING, false, false, true, "", -1, 1),
                                 field("points", field_types::INT32, false),};

    Collection* coll1 = collectionManager.create_collection("coll1", 1, fields, "points").get();

    nlohmann::json doc;
    doc["id"] = "0";
    doc["title"] = "White Bread";
    doc["points"] = 100;
    ASSERT_TRUE(coll1->add(doc.dump()).ok());

    auto results = coll1->search("brown bread",
                                 {"title"}, "", {}, {}, {0}, 3, 1, FREQUENCY, {true}, 5,
                                 spp::sparse_hash_set<std::string>(),
                                 spp::sparse_hash_set<std::string>(), 10, "", 30, 4, "model_numbers", 20, {}, {}, {}, 0,
                                 "<mark>", "</mark>", {}, 1000, true, false, true, "", false, 6000 * 1000, 4, 7, fallback,
                                 4, {always}).get();

    ASSERT_EQ(1, results["found"].get<size_t>());
    ASSERT_EQ(1, results["hits"].size());
    ASSERT_STREQ("0", results["hits"][0]["document"]["id"].get<std::string>().c_str());

    ASSERT_EQ(1, results["hits"][0]["highlights"].size());
    ASSERT_EQ("White <mark>Bread</mark>", results["hits"][0]["highlight"]["title"]["snippet"].get<std::string>());
    collectionManager.drop_collection("coll1");
}

TEST_F(CollectionInfixSearchTest, InfixWithFiltering) {
    std::vector<field> fields = {field("title", field_types::STRING, false, false, true, "", -1, 1),
                                 field("points", field_types::INT32, false),};

    Collection* coll1 = collectionManager.create_collection("coll1", 1, fields, "points").get();

    nlohmann::json doc1;
    doc1["id"] = "0";
    doc1["title"] = "GH100037IN8900X";
    doc1["points"] = 100;

    nlohmann::json doc2;
    doc2["id"] = "1";
    doc2["title"] = "XH100037IN8900X";
    doc2["points"] = 200;

    ASSERT_TRUE(coll1->add(doc1.dump()).ok());
    ASSERT_TRUE(coll1->add(doc2.dump()).ok());

    auto results = coll1->search("37in8",
                                 {"title"}, "points: 200", {}, {}, {0}, 3, 1, FREQUENCY, {true}, 5,
                                 spp::sparse_hash_set<std::string>(),
                                 spp::sparse_hash_set<std::string>(), 10, "", 30, 4, "title", 20, "", "", {}, 0,
                                 "<mark>", "</mark>", {}, 1000, true, false, true, "", false, 6000 * 1000, 4, 7, fallback,
                                 4, {always}).get();

    ASSERT_EQ(1, results["found"].get<size_t>());
    ASSERT_EQ(1, results["hits"].size());
    ASSERT_STREQ("1", results["hits"][0]["document"]["id"].get<std::string>().c_str());

    // filtering + exclusion via curation
    nlohmann::json doc3;
    doc3["id"] = "2";
    doc3["title"] = "RH100037IN8900X";
    doc3["points"] = 300;
    ASSERT_TRUE(coll1->add(doc3.dump()).ok());

    results = coll1->search("37IN8", {"title"}, "points:>= 200", {}, {}, {0}, 3, 1, FREQUENCY, {true}, 5,
                             spp::sparse_hash_set<std::string>(),
                             spp::sparse_hash_set<std::string>(), 10, "", 30, 4, "title", 20, "", "2", {}, 0,
                             "<mark>", "</mark>", {}, 1000, true, false, true, "", false, 6000 * 1000, 4, 7, fallback,
                             4, {always}).get();

    ASSERT_EQ(1, results["found"].get<size_t>());
    ASSERT_EQ(1, results["hits"].size());
    ASSERT_STREQ("1", results["hits"][0]["document"]["id"].get<std::string>().c_str());

    auto schema_json =
            R"({
                "name": "Foods",
                "fields": [
                    {"name": "title", "type": "string", "infix": true},
                    {"name": "summary", "type": "string", "infix": true},
                    {"name": "rating", "type": "int32"}
                ]
            })"_json;
    std::vector<nlohmann::json> documents = {
            R"({
                "title": "Spicy Chicken Tacos",
                "summary": "These are tacos made with spicy chicken fillings.",
                "rating": 2
            })"_json,
             R"({
                "title": "Salad With Taco Toppings",
                "summary": "Healthy salad with taco seasoning topping.",
                "rating": 3
            })"_json,
             R"({
                "title": "Beef Street Tacos",
                "summary": "Just like eating in Mexico!",
                "rating": 1
            })"_json,
             R"({
                "title": "Bean Burritos",
                "summary": "Home made beans wrapped in a tortilla.",
                "rating": 3
            })"_json,
             R"({
                "title": "Cheese Enchiladas",
                "summary": "Fresh cheese tortilla wrapped and baked.",
                "rating": 2
            })"_json,
             R"({
                "title": "Green Sauce Tacoquitos",
                "summary": "Deep fried tacos covered in green sauce.",
                "rating": 5
            })"_json,
             R"({
                "title": "Susan's SuperTacosSupereme",
                "summary": "The famous chef Susan Pancakey's taco supreme.",
                "rating": 1
            })"_json,
    };
    auto collection_create_op = collectionManager.create_collection(schema_json);
    ASSERT_TRUE(collection_create_op.ok());
    for (auto const &json: documents) {
        auto add_op = collection_create_op.get()->add(json.dump());
        if (!add_op.ok()) {
            LOG(INFO) << add_op.error();
        }
        ASSERT_TRUE(add_op.ok());
    }

    std::map<std::string, std::string> req_params = {
            {"collection", "Foods"},
            {"q", "taco"},
            {"query_by", "title,summary"},
            {"infix", "always,always"},
            {"filter_by", "rating:>=2 && rating:<=4"},
    };
    nlohmann::json embedded_params;
    std::string json_res;
    auto now_ts = std::chrono::duration_cast<std::chrono::microseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count();

    auto search_op = collectionManager.do_search(req_params, embedded_params, json_res, now_ts);
    nlohmann::json result = nlohmann::json::parse(json_res);

    ASSERT_EQ(2, result["found"].get<size_t>());
    ASSERT_EQ(2, result["hits"].size());
    ASSERT_EQ("1", result["hits"][0]["document"]["id"].get<std::string>());
    ASSERT_EQ(3, result["hits"][0]["document"]["rating"].get<std::int32_t>());
    ASSERT_EQ("Salad With Taco Toppings", result["hits"][0]["document"]["title"].get<std::string>());
    ASSERT_EQ("0", result["hits"][1]["document"]["id"].get<std::string>());
    ASSERT_EQ(2, result["hits"][1]["document"]["rating"].get<std::int32_t>());
    ASSERT_EQ("Spicy Chicken Tacos", result["hits"][1]["document"]["title"].get<std::string>());

    collectionManager.drop_collection("coll1");
}

TEST_F(CollectionInfixSearchTest, RespectPrefixAndSuffixLimits) {
    std::vector<field> fields = {field("title", field_types::STRING, false, false, true, "", -1, 1),
                                 field("points", field_types::INT32, false),};

    Collection* coll1 = collectionManager.create_collection("coll1", 1, fields, "points").get();

    nlohmann::json doc;
    doc["id"] = "0";
    doc["title"] = "GH100037IN8900X";
    doc["points"] = 100;
    ASSERT_TRUE(coll1->add(doc.dump()).ok());

    doc["id"] = "1";
    doc["title"] = "X100037SG89007120X";
    doc["points"] = 100;
    ASSERT_TRUE(coll1->add(doc.dump()).ok());

    // check extra prefixes

    auto results = coll1->search("100037",
                            {"title"}, "", {}, {}, {0}, 3, 1, FREQUENCY, {true}, 5,
                            spp::sparse_hash_set<std::string>(),
                            spp::sparse_hash_set<std::string>(), 10, "", 30, 4, "title", 20, {}, {}, {}, 0,
                            "<mark>", "</mark>", {}, 1000, true, false, true, "", false, 6000 * 1000, 4, 7, fallback,
                            4, {always}, 1).get();

    ASSERT_EQ(1, results["found"].get<size_t>());
    ASSERT_EQ(1, results["hits"].size());
    ASSERT_STREQ("1", results["hits"][0]["document"]["id"].get<std::string>().c_str());

    results = coll1->search("100037",
                            {"title"}, "", {}, {}, {0}, 3, 1, FREQUENCY, {true}, 5,
                            spp::sparse_hash_set<std::string>(),
                            spp::sparse_hash_set<std::string>(), 10, "", 30, 4, "title", 20, {}, {}, {}, 0,
                            "<mark>", "</mark>", {}, 1000, true, false, true, "", false, 6000 * 1000, 4, 7, fallback,
                            4, {always}, 2).get();

    ASSERT_EQ(2, results["found"].get<size_t>());
    ASSERT_EQ(2, results["hits"].size());
    ASSERT_STREQ("1", results["hits"][0]["document"]["id"].get<std::string>().c_str());
    ASSERT_STREQ("0", results["hits"][1]["document"]["id"].get<std::string>().c_str());

    // check extra suffixes
    results = coll1->search("8900",
                            {"title"}, "", {}, {}, {0}, 3, 1, FREQUENCY, {true}, 5,
                            spp::sparse_hash_set<std::string>(),
                            spp::sparse_hash_set<std::string>(), 10, "", 30, 4, "title", 20, {}, {}, {}, 0,
                            "<mark>", "</mark>", {}, 1000, true, false, true, "", false, 6000 * 1000, 4, 7, fallback,
                            4, {always}, INT16_MAX, 2).get();

    ASSERT_EQ(1, results["found"].get<size_t>());
    ASSERT_EQ(1, results["hits"].size());
    ASSERT_STREQ("0", results["hits"][0]["document"]["id"].get<std::string>().c_str());

    results = coll1->search("8900",
                            {"title"}, "", {}, {}, {0}, 3, 1, FREQUENCY, {true}, 5,
                            spp::sparse_hash_set<std::string>(),
                            spp::sparse_hash_set<std::string>(), 10, "", 30, 4, "title", 20, {}, {}, {}, 0,
                            "<mark>", "</mark>", {}, 1000, true, false, true, "", false, 6000 * 1000, 4, 7, fallback,
                            4, {always}, INT16_MAX, 5).get();

    ASSERT_EQ(2, results["found"].get<size_t>());
    ASSERT_EQ(2, results["hits"].size());
    ASSERT_STREQ("1", results["hits"][0]["document"]["id"].get<std::string>().c_str());
    ASSERT_STREQ("0", results["hits"][1]["document"]["id"].get<std::string>().c_str());

    collectionManager.drop_collection("coll1");
}

TEST_F(CollectionInfixSearchTest, InfixSpecificField) {
    std::vector<field> fields = {field("title", field_types::STRING, false, false, true, "", -1, 1),
                                 field("description", field_types::STRING, false, false, true, "", -1, 1),
                                 field("points", field_types::INT32, false),};

    Collection* coll1 = collectionManager.create_collection("coll1", 1, fields, "points").get();

    nlohmann::json doc;
    doc["id"] = "0";
    doc["title"] = "GH100037IN8900X";
    doc["description"] = "foobar";
    doc["points"] = 100;
    ASSERT_TRUE(coll1->add(doc.dump()).ok());

    doc["id"] = "1";
    doc["title"] = "foobar";
    doc["description"] = "GH100037IN8900X";
    doc["points"] = 100;
    ASSERT_TRUE(coll1->add(doc.dump()).ok());

    auto results = coll1->search("100037",
                                 {"title", "description"}, "", {}, {}, {0}, 3, 1, FREQUENCY, {true}, 5,
                                 spp::sparse_hash_set<std::string>(),
                                 spp::sparse_hash_set<std::string>(), 10, "", 30, 4, "title", 20, {}, {}, {}, 0,
                                 "<mark>", "</mark>", {}, 1000, true, false, true, "", false, 6000 * 1000, 4, 7, fallback,
                                 4, {always, off}).get();

    ASSERT_EQ(1, results["found"].get<size_t>());
    ASSERT_EQ(1, results["hits"].size());
    ASSERT_STREQ("0", results["hits"][0]["document"]["id"].get<std::string>().c_str());

    results = coll1->search("100037",
                            {"title", "description"}, "", {}, {}, {0}, 3, 1, FREQUENCY, {true}, 5,
                            spp::sparse_hash_set<std::string>(),
                            spp::sparse_hash_set<std::string>(), 10, "", 30, 4, "title", 20, {}, {}, {}, 0,
                            "<mark>", "</mark>", {}, 1000, true, false, true, "", false, 6000 * 1000, 4, 7, fallback,
                            4, {off, always}).get();

    ASSERT_EQ(1, results["found"].get<size_t>());
    ASSERT_EQ(1, results["hits"].size());
    ASSERT_STREQ("1", results["hits"][0]["document"]["id"].get<std::string>().c_str());

    // highlight infix match only on infix-searched field
    doc["id"] = "2";
    doc["title"] = "fuzzbuzz HYU16736GY6372";
    doc["description"] = "HYU16736GY6372";
    doc["points"] = 100;
    ASSERT_TRUE(coll1->add(doc.dump()).ok());

    results = coll1->search("16736",
                            {"title", "description"}, "", {}, {}, {0}, 3, 1, FREQUENCY, {true}, 5,
                            spp::sparse_hash_set<std::string>(),
                            spp::sparse_hash_set<std::string>(), 10, "", 30, 4, "title", 20, {}, {}, {}, 0,
                            "<mark>", "</mark>", {}, 1000, true, false, true, "", false, 6000 * 1000, 4, 7, fallback,
                            4, {off, always}).get();

    ASSERT_EQ(1, results["found"].get<size_t>());
    ASSERT_EQ(1, results["hits"].size());
    ASSERT_STREQ("2", results["hits"][0]["document"]["id"].get<std::string>().c_str());

    ASSERT_EQ(1, results["hits"][0]["highlights"].size());
    ASSERT_EQ("description", results["hits"][0]["highlights"][0]["field"].get<std::string>());
    ASSERT_EQ("<mark>HYU16736GY6372</mark>", results["hits"][0]["highlights"][0]["snippet"].get<std::string>());
    ASSERT_FALSE(results["hits"][0]["highlights"][0].contains("value"));

    collectionManager.drop_collection("coll1");
}

TEST_F(CollectionInfixSearchTest, InfixOneOfManyFields) {
    nlohmann::json schema = R"({
        "name": "coll1",
        "enable_nested_fields": true,
        "fields": [
            {"name": "content", "type": "object"},
            {"name": "data.title", "type": "string"},
            {"name": "data.idClient", "type": "string"},
            {"name": "data.jobNumber", "type": "string", "infix": true}
        ]
    })"_json;

    Collection* coll1 = collectionManager.create_collection(schema).get();

    nlohmann::json doc = R"(
        {
            "data": {
                "idFS": "xx",
                "jobNumber": "XX_XX-EG00907",
                "idClient": "862323",
                "title": "my title"
            },
            "content": {
                "task": "my task",
                "description": "my description",
                "status": "my status"
            }
    })"_json;
    ASSERT_TRUE(coll1->add(doc.dump()).ok());

    auto results = coll1->search("EG00907",
                                 {"data.title", "content", "data.idClient", "data.jobNumber"}, "", {}, {}, {0},
                                 3, 1, FREQUENCY, {true}, 5,
                                 spp::sparse_hash_set<std::string>(),
                                 spp::sparse_hash_set<std::string>(), 10, "", 30, 4, "title", 20, {}, {}, {}, 0,
                                 "<mark>", "</mark>", {}, 1000, true, false, true, "", false, 6000 * 1000, 4, 7, fallback,
                                 4, {off, off, off, always}).get();

    ASSERT_EQ(1, results["found"].get<size_t>());
    ASSERT_EQ(1, results["hits"].size());
}

TEST_F(CollectionInfixSearchTest, InfixDeleteAndUpdate) {
    std::vector<field> fields = {field("title", field_types::STRING, false, false, true, "", -1, 1),
                                 field("points", field_types::INT32, false),};

    Collection* coll1 = collectionManager.create_collection("coll1", 1, fields, "points").get();

    nlohmann::json doc;
    doc["id"] = "0";
    doc["title"] = "GH100037IN8900X";
    doc["points"] = 100;
    ASSERT_TRUE(coll1->add(doc.dump()).ok());

    auto results = coll1->search("100037",
                                 {"title"}, "", {}, {}, {0}, 3, 1, FREQUENCY, {true}, 5,
                                 spp::sparse_hash_set<std::string>(),
                                 spp::sparse_hash_set<std::string>(), 10, "", 30, 4, "title", 20, {}, {}, {}, 0,
                                 "<mark>", "</mark>", {}, 1000, true, false, true, "", false, 6000 * 1000, 4, 7, fallback,
                                 4, {always}).get();

    ASSERT_EQ(1, results["found"].get<size_t>());
    ASSERT_EQ(1, results["hits"].size());
    ASSERT_STREQ("0", results["hits"][0]["document"]["id"].get<std::string>().c_str());

    coll1->remove("0");

    for(size_t i = 0; i < coll1->_get_index()->_get_infix_index().at("title").size(); i++) {
        ASSERT_EQ(0, coll1->_get_index()->_get_infix_index().at("title").at(i)->size());
    }

    results = coll1->search("100037",
                        {"title"}, "", {}, {}, {0}, 3, 1, FREQUENCY, {true}, 5,
                        spp::sparse_hash_set<std::string>(),
                        spp::sparse_hash_set<std::string>(), 10, "", 30, 4, "title", 20, {}, {}, {}, 0,
                        "<mark>", "</mark>", {}, 1000, true, false, true, "", false, 6000 * 1000, 4, 7, fallback,
                        4, {always}).get();

    ASSERT_EQ(0, results["found"].get<size_t>());
    ASSERT_EQ(0, results["hits"].size());

    // add the document again and then update it
    ASSERT_TRUE(coll1->add(doc.dump()).ok());

    results = coll1->search("100037",
                            {"title"}, "", {}, {}, {0}, 3, 1, FREQUENCY, {true}, 5,
                            spp::sparse_hash_set<std::string>(),
                            spp::sparse_hash_set<std::string>(), 10, "", 30, 4, "title", 20, {}, {}, {}, 0,
                            "<mark>", "</mark>", {}, 1000, true, false, true, "", false, 6000 * 1000, 4, 7, fallback,
                            4, {always}).get();

    ASSERT_EQ(1, results["found"].get<size_t>());
    ASSERT_EQ(1, results["hits"].size());

    doc["title"] = "YHD3342D78912";
    ASSERT_TRUE(coll1->add(doc.dump(), UPSERT).ok());

    results = coll1->search("342D78",
                            {"title"}, "", {}, {}, {0}, 3, 1, FREQUENCY, {true}, 5,
                            spp::sparse_hash_set<std::string>(),
                            spp::sparse_hash_set<std::string>(), 10, "", 30, 4, "title", 20, {}, {}, {}, 0,
                            "<mark>", "</mark>", {}, 1000, true, false, true, "", false, 6000 * 1000, 4, 7, fallback,
                            4, {always}).get();

    ASSERT_EQ(1, results["found"].get<size_t>());
    ASSERT_EQ(1, results["hits"].size());
    ASSERT_STREQ("0", results["hits"][0]["document"]["id"].get<std::string>().c_str());

    results = coll1->search("100037",
                            {"title"}, "", {}, {}, {0}, 3, 1, FREQUENCY, {true}, 5,
                            spp::sparse_hash_set<std::string>(),
                            spp::sparse_hash_set<std::string>(), 10, "", 30, 4, "title", 20, {}, {}, {}, 0,
                            "<mark>", "</mark>", {}, 1000, true, false, true, "", false, 6000 * 1000, 4, 7, fallback,
                            4, {always}).get();

    ASSERT_EQ(0, results["found"].get<size_t>());
    ASSERT_EQ(0, results["hits"].size());

    std::string key = "yhd3342d78912";
    auto strhash = StringUtils::hash_wy(key.c_str(), key.size());
    const auto& infix_sets = coll1->_get_index()->_get_infix_index().at("title");
    ASSERT_EQ(1, infix_sets[strhash % 4]->size());

    for(size_t i = 0; i < infix_sets.size(); i++) {
        if(i != strhash % 4) {
            ASSERT_EQ(0, infix_sets[i]->size());
        }
    }

    collectionManager.drop_collection("coll1");
}

TEST_F(CollectionInfixSearchTest, MultiFieldInfixSearch) {
    std::vector<field> fields = {field("title", field_types::STRING, false, false, true, "", -1, 1),
                                 field("mpn", field_types::STRING, false, false, true, "", -1, 1),
                                 field("points", field_types::INT32, false),};

    Collection* coll1 = collectionManager.create_collection("coll1", 1, fields, "points").get();

    nlohmann::json doc;
    doc["id"] = "0";
    doc["title"] = "100037 Shoe";
    doc["mpn"] = "HYDGHSGAH";
    doc["points"] = 100;
    ASSERT_TRUE(coll1->add(doc.dump()).ok());

    doc["id"] = "1";
    doc["title"] = "Running Shoe";
    doc["mpn"] = "GHX100037IN";
    doc["points"] = 100;
    ASSERT_TRUE(coll1->add(doc.dump()).ok());

    auto results = coll1->search("100037",
                                 {"title", "mpn"}, "", {}, {}, {0}, 3, 1, FREQUENCY, {true}, 5,
                                 spp::sparse_hash_set<std::string>(),
                                 spp::sparse_hash_set<std::string>(), 10, "", 30, 4, "title", 20, {}, {}, {}, 0,
                                 "<mark>", "</mark>", {}, 1000, true, false, true, "", false, 6000 * 1000, 4, 7, fallback,
                                 4, {always}).get();

    ASSERT_EQ(2, results["found"].get<size_t>());
    ASSERT_EQ(2, results["hits"].size());

    collectionManager.drop_collection("coll1");
}

TEST_F(CollectionInfixSearchTest, DeleteDocWithInfixIndex) {
    std::vector<field> fields = {field("title", field_types::STRING, false, false, true, "", -1, 1),
                                 field("mpn", field_types::STRING, false, false, true, "", -1, 1),
                                 field("points", field_types::INT32, false),};

    Collection* coll1 = collectionManager.create_collection("coll1", 1, fields, "points").get();

    nlohmann::json doc;
    doc["id"] = "0";
    doc["title"] = "Running Shoe";
    doc["mpn"] = "HYDGHSGAH";
    doc["points"] = 100;
    ASSERT_TRUE(coll1->add(doc.dump()).ok());

    doc["id"] = "1";
    doc["title"] = "Running Band";
    doc["mpn"] = "GHX100037IN";
    doc["points"] = 100;
    ASSERT_TRUE(coll1->add(doc.dump()).ok());

    auto results = coll1->search("nni",
                                 {"title"}, "", {}, {}, {0}, 3, 1, FREQUENCY, {true}, 5,
                                 spp::sparse_hash_set<std::string>(),
                                 spp::sparse_hash_set<std::string>(), 10, "", 30, 4, "title", 20, {}, {}, {}, 0,
                                 "<mark>", "</mark>", {}, 1000, true, false, true, "", false, 6000 * 1000, 4, 7, fallback,
                                 4, {always}).get();

    ASSERT_EQ(2, results["found"].get<size_t>());
    ASSERT_EQ(2, results["hits"].size());

    // drop one document

    coll1->remove("0");

    // search again

    results = coll1->search("nni",
                            {"title"}, "", {}, {}, {0}, 3, 1, FREQUENCY, {true}, 5,
                            spp::sparse_hash_set<std::string>(),
                            spp::sparse_hash_set<std::string>(), 10, "", 30, 4, "title", 20, {}, {}, {}, 0,
                            "<mark>", "</mark>", {}, 1000, true, false, true, "", false, 6000 * 1000, 4, 7, fallback,
                            4, {always}).get();

    ASSERT_EQ(1, results["found"].get<size_t>());
    ASSERT_EQ(1, results["hits"].size());
    ASSERT_STREQ("1", results["hits"][0]["document"]["id"].get<std::string>().c_str());

    collectionManager.drop_collection("coll1");
}
namespace {
    Option<nlohmann::json> infix_search(Collection* coll, const std::string& q, const std::string& query_by,
                                        enable_t infix_mode, size_t max_extra_prefix = INT16_MAX,
                                        size_t max_extra_suffix = INT16_MAX) {
        return coll->search(q, {query_by}, "", {}, {}, {0}, 10, 1, FREQUENCY, {true}, 5,
                            spp::sparse_hash_set<std::string>(),
                            spp::sparse_hash_set<std::string>(), 10, "", 30, 4, "", 20, {}, {}, {}, 0,
                            "<mark>", "</mark>", {}, 1000, true, false, true, "", false, 6000 * 1000, 4, 7, fallback,
                            4, {infix_mode}, max_extra_prefix, max_extra_suffix);
    }

    std::vector<std::string> hit_ids(const nlohmann::json& results) {
        std::vector<std::string> ids;
        for(const auto& hit: results["hits"]) {
            ids.push_back(hit["document"]["id"].get<std::string>());
        }
        std::sort(ids.begin(), ids.end());
        return ids;
    }
}

TEST_F(CollectionInfixSearchTest, TrigramSchemaValidation) {
    nlohmann::json schema = R"({
        "name": "coll1",
        "fields": [{"name": "mpn", "type": "string", "trigram": "yes"}]
    })"_json;

    auto op = collectionManager.create_collection(schema);
    ASSERT_FALSE(op.ok());
    ASSERT_EQ("The `trigram` property of the field `mpn` should be a boolean.", op.error());

    schema = R"({
        "name": "coll1",
        "fields": [{"name": "mpn", "type": "string", "infix": false, "trigram": true}]
    })"_json;

    op = collectionManager.create_collection(schema);
    ASSERT_FALSE(op.ok());
    ASSERT_EQ("The `trigram` property of the field `mpn` requires `infix` to be enabled.", op.error());

    // trigram implies infix
    schema = R"({
        "name": "coll1",
        "fields": [
            {"name": "mpn", "type": "string", "trigram": true},
            {"name": "title", "type": "string"}
        ]
    })"_json;

    op = collectionManager.create_collection(schema);
    ASSERT_TRUE(op.ok());
    Collection* coll1 = op.get();

    auto summary = coll1->get_summary_json();
    ASSERT_EQ("mpn", summary["fields"][0]["name"]);
    ASSERT_TRUE(summary["fields"][0]["infix"].get<bool>());
    ASSERT_TRUE(summary["fields"][0]["trigram"].get<bool>());
    // property is only emitted when enabled
    ASSERT_EQ(0, summary["fields"][1].count("trigram"));

    ASSERT_EQ(1, coll1->_get_index()->_get_trigram_index().size());
    ASSERT_EQ(1, coll1->_get_index()->_get_trigram_index().count("mpn"));
    ASSERT_EQ(1, coll1->_get_index()->_get_infix_index().count("mpn"));

    collectionManager.drop_collection("coll1");
}

TEST_F(CollectionInfixSearchTest, TrigramResultsMatchInfixScan) {
    nlohmann::json schema = R"({
        "name": "plain",
        "fields": [{"name": "mpn", "type": "string[]", "infix": true}]
    })"_json;
    auto create_op = collectionManager.create_collection(schema);
    ASSERT_TRUE(create_op.ok()) << create_op.error();
    Collection* plain = create_op.get();

    // create_collection() normalizes the request in place, so use a fresh request for the second collection
    schema = R"({
        "name": "trigram",
        "fields": [{"name": "mpn", "type": "string[]", "trigram": true}]
    })"_json;
    create_op = collectionManager.create_collection(schema);
    ASSERT_TRUE(create_op.ok()) << create_op.error();
    Collection* trigram = create_op.get();

    std::vector<std::vector<std::string>> values = {
        {"GH100037IN8900X", "SessionSuspendTimeout"},
        {"X100037SG89007120X"},
        {"157B2210", "6PK2100"},
        {"HYDGHSGAH", "K2100"},
        {"پودرخمیرپیراشکی"},
        {"TH123Y", "GH3223YAA", "87623Y8"},
    };

    for(size_t i = 0; i < values.size(); i++) {
        nlohmann::json doc;
        doc["id"] = std::to_string(i);
        doc["mpn"] = values[i];
        ASSERT_TRUE(plain->add(doc.dump()).ok());
        ASSERT_TRUE(trigram->add(doc.dump()).ok());
    }

    struct q_t { std::string q; size_t prefix; size_t suffix; };
    std::vector<q_t> queries = {
        {"100037", INT16_MAX, INT16_MAX}, {"100037", 1, INT16_MAX}, {"8900", INT16_MAX, 1},
        {"b2210", INT16_MAX, INT16_MAX}, {"b22", INT16_MAX, INT16_MAX}, {"k2100", INT16_MAX, INT16_MAX},
        {"suspendtimeout", INT16_MAX, INT16_MAX}, {"timeout", INT16_MAX, INT16_MAX},
        {"23y", INT16_MAX, INT16_MAX}, {"پیراشکی", INT16_MAX, INT16_MAX}, {"nomatch", INT16_MAX, INT16_MAX},
        // shorter than a trigram: served by the fallback scan
        {"3y", INT16_MAX, INT16_MAX}, {"21", INT16_MAX, INT16_MAX},
    };

    for(const auto& q: queries) {
        for(auto mode: {always, fallback}) {
            auto plain_res = infix_search(plain, q.q, "mpn", mode, q.prefix, q.suffix);
            auto trigram_res = infix_search(trigram, q.q, "mpn", mode, q.prefix, q.suffix);
            ASSERT_TRUE(plain_res.ok());
            ASSERT_TRUE(trigram_res.ok());
            ASSERT_EQ(hit_ids(plain_res.get()), hit_ids(trigram_res.get())) << "query: " << q.q;
            ASSERT_EQ(plain_res.get()["found"], trigram_res.get()["found"]) << "query: " << q.q;
        }
    }

    // sanity check a few concrete expectations from issue #393
    ASSERT_EQ(std::vector<std::string>{"2"}, hit_ids(infix_search(trigram, "B2210", "mpn", always).get()));
    ASSERT_EQ(std::vector<std::string>{"2"}, hit_ids(infix_search(trigram, "B22", "mpn", always).get()));
    ASSERT_EQ(std::vector<std::string>{"0"}, hit_ids(infix_search(trigram, "SuspendTimeout", "mpn", always).get()));

    collectionManager.drop_collection("plain");
    collectionManager.drop_collection("trigram");
}

TEST_F(CollectionInfixSearchTest, TrigramDeleteAndUpdate) {
    nlohmann::json schema = R"({
        "name": "coll1",
        "fields": [{"name": "mpn", "type": "string", "trigram": true}]
    })"_json;
    auto create_op = collectionManager.create_collection(schema);
    ASSERT_TRUE(create_op.ok()) << create_op.error();
    Collection* coll1 = create_op.get();
    auto trigram_index = coll1->_get_index()->_get_trigram_index().at("mpn");

    ASSERT_TRUE(coll1->add(R"({"id": "0", "mpn": "GH100037IN8900X"})").ok());
    ASSERT_TRUE(coll1->add(R"({"id": "1", "mpn": "X100037SG89007120X"})").ok());
    ASSERT_TRUE(coll1->add(R"({"id": "2", "mpn": "X100037SG89007120X"})").ok());
    ASSERT_EQ(2, trigram_index->num_tokens());

    ASSERT_EQ((std::vector<std::string>{"0", "1", "2"}), hit_ids(infix_search(coll1, "00037", "mpn", always).get()));

    // token is still referenced by doc 2, so it must remain in the trigram index
    ASSERT_TRUE(coll1->remove("1").ok());
    ASSERT_EQ(2, trigram_index->num_tokens());
    ASSERT_EQ((std::vector<std::string>{"0", "2"}), hit_ids(infix_search(coll1, "00037", "mpn", always).get()));

    // update replaces the token
    ASSERT_TRUE(coll1->add(R"({"id": "2", "mpn": "ZZ999QQ"})", UPDATE).ok());
    ASSERT_EQ(2, trigram_index->num_tokens());
    ASSERT_TRUE(trigram_index->contains("zz999qq"));
    ASSERT_FALSE(trigram_index->contains("x100037sg89007120x"));
    ASSERT_EQ((std::vector<std::string>{"0"}), hit_ids(infix_search(coll1, "00037", "mpn", always).get()));
    ASSERT_EQ((std::vector<std::string>{"2"}), hit_ids(infix_search(coll1, "999q", "mpn", always).get()));

    ASSERT_TRUE(coll1->remove("0").ok());
    ASSERT_TRUE(coll1->remove("2").ok());
    ASSERT_EQ(0, trigram_index->num_tokens());
    ASSERT_EQ(0, trigram_index->num_trigrams());

    collectionManager.drop_collection("coll1");
}

TEST_F(CollectionInfixSearchTest, TrigramPersistsAcrossRestart) {
    nlohmann::json schema = R"({
        "name": "coll1",
        "fields": [{"name": "mpn", "type": "string", "trigram": true}, {"name": "title", "type": "string"}]
    })"_json;
    auto create_op = collectionManager.create_collection(schema);
    ASSERT_TRUE(create_op.ok()) << create_op.error();
    Collection* coll1 = create_op.get();
    ASSERT_TRUE(coll1->add(R"({"id": "0", "mpn": "157B2210", "title": "Valve"})").ok());

    collectionManager.dispose();
    delete store;

    store = new Store(test_tmp_path("/collection_infix"));
    collectionManager.init(store, 1.0, "auth_key", quit);
    ASSERT_TRUE(collectionManager.load(8, 1000).ok());

    coll1 = collectionManager.get_collection("coll1").get();
    ASSERT_NE(nullptr, coll1);
    ASSERT_TRUE(coll1->get_schema().at("mpn").trigram);
    ASSERT_TRUE(coll1->get_schema().at("mpn").infix);
    ASSERT_FALSE(coll1->get_schema().at("title").trigram);

    ASSERT_EQ(1, coll1->_get_index()->_get_trigram_index().at("mpn")->num_tokens());
    ASSERT_EQ(std::vector<std::string>{"0"}, hit_ids(infix_search(coll1, "b2210", "mpn", always).get()));

    collectionManager.drop_collection("coll1");
}

TEST_F(CollectionInfixSearchTest, TrigramAlterSchema) {
    nlohmann::json schema = R"({
        "name": "coll1",
        "fields": [{"name": "title", "type": "string"}]
    })"_json;
    auto create_op = collectionManager.create_collection(schema);
    ASSERT_TRUE(create_op.ok()) << create_op.error();
    Collection* coll1 = create_op.get();
    ASSERT_TRUE(coll1->add(R"({"id": "0", "title": "Valve", "mpn": "157B2210"})").ok());

    auto alter_payload = R"({"fields": [{"name": "mpn", "type": "string", "trigram": true}]})"_json;
    auto alter_op = coll1->alter(alter_payload);
    ASSERT_TRUE(alter_op.ok()) << alter_op.error();

    ASSERT_EQ(1, coll1->_get_index()->_get_trigram_index().count("mpn"));
    ASSERT_EQ(std::vector<std::string>{"0"}, hit_ids(infix_search(coll1, "b2210", "mpn", always).get()));

    alter_payload = R"({"fields": [{"name": "mpn", "drop": true}]})"_json;
    alter_op = coll1->alter(alter_payload);
    ASSERT_TRUE(alter_op.ok()) << alter_op.error();

    ASSERT_EQ(0, coll1->_get_index()->_get_trigram_index().size());
    ASSERT_EQ(0, coll1->_get_index()->_get_infix_index().size());

    collectionManager.drop_collection("coll1");
}

TEST_F(CollectionInfixSearchTest, TrigramInfixFilterMatchesScan) {
    // infix filtering (`filter_by: field:*abc*`) goes through the same leaf lookup as infix search, so it must also
    // be served by the trigram index with results identical to the full token scan
    nlohmann::json schema = R"({
        "name": "plain",
        "fields": [{"name": "mpn", "type": "string[]", "infix": true}]
    })"_json;
    auto create_op = collectionManager.create_collection(schema);
    ASSERT_TRUE(create_op.ok()) << create_op.error();
    Collection* plain = create_op.get();

    schema = R"({
        "name": "trigram",
        "fields": [{"name": "mpn", "type": "string[]", "trigram": true}]
    })"_json;
    create_op = collectionManager.create_collection(schema);
    ASSERT_TRUE(create_op.ok()) << create_op.error();
    Collection* trigram = create_op.get();

    std::vector<std::vector<std::string>> values = {
        {"GH100037IN8900X", "SessionSuspendTimeout"},
        {"X100037SG89007120X"},
        {"157B2210", "6PK2100"},
        {"HYDGHSGAH", "K2100"},
        {"TH123Y", "GH3223YAA", "87623Y8"},
    };

    for(size_t i = 0; i < values.size(); i++) {
        nlohmann::json doc;
        doc["id"] = std::to_string(i);
        doc["mpn"] = values[i];
        ASSERT_TRUE(plain->add(doc.dump()).ok());
        ASSERT_TRUE(trigram->add(doc.dump()).ok());
    }

    auto filter_ids = [](Collection* coll, const std::string& filter) {
        auto res = coll->search("*", {}, filter, {}, {}, {0}, 10, 1, FREQUENCY, {false});
        EXPECT_TRUE(res.ok()) << res.error();
        return res.ok() ? hit_ids(res.get()) : std::vector<std::string>{"ERROR"};
    };

    for(const std::string& filter: {"mpn: *100037*", "mpn: *b22*", "mpn: *timeout*", "mpn: *23y*",
                                    "mpn: [*k2100*, *8900*]", "mpn: *zzz*", "mpn: *3y*", "mpn: *21*"}) {
        ASSERT_EQ(filter_ids(plain, filter), filter_ids(trigram, filter)) << "filter: " << filter;
    }

    ASSERT_EQ((std::vector<std::string>{"0", "1"}), filter_ids(trigram, "mpn: *100037*"));
    ASSERT_EQ(std::vector<std::string>{"2"}, filter_ids(trigram, "mpn: *b22*"));

    collectionManager.drop_collection("plain");
    collectionManager.drop_collection("trigram");
}
