#include <gtest/gtest.h>
#include <string>
#include <vector>
#include <fstream>
#include <algorithm>
#include <filesystem>
#include <collection_manager.h>
#include "collection.h"
#include "embedder_manager.h"
#include "http_client.h"
#include "test_tmp_path.h"

class CollectionAllFieldsTest : public ::testing::Test {
protected:
    Store *store;
    CollectionManager & collectionManager = CollectionManager::get_instance();
    std::atomic<bool> quit = false;

    std::vector<std::string> query_fields;
    std::vector<sort_by> sort_fields;

    void setupCollection() {
        std::string state_dir_path = test_tmp_path("/collection_all_fields");
        LOG(INFO) << "Truncating and creating: " << state_dir_path;
        system(("rm -rf "+state_dir_path+" && mkdir -p "+state_dir_path).c_str());
        system(("mkdir -p " + test_models_dir()).c_str());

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

TEST_F(CollectionAllFieldsTest, IndexDocsWithoutSchema) {
    Collection *coll1;

    std::ifstream infile(std::string(ROOT_DIR)+"test/multi_field_documents.jsonl");
    std::vector<field> fields = {};

    std::vector<sort_by> sort_fields = { sort_by("points", "DESC") };

    // try to create collection with random fallback field type
    auto bad_coll_op = collectionManager.create_collection("coll_bad", 1, fields, "", 0, "blah");
    ASSERT_FALSE(bad_coll_op.ok());
    ASSERT_EQ("Field `.*` has an invalid type.", bad_coll_op.error());

    coll1 = collectionManager.get_collection("coll1").get();
    if(coll1 == nullptr) {
        auto coll_op = collectionManager.create_collection("coll1", 1, fields, "", 0, field_types::AUTO);
        coll1 = coll_op.get();
    }

    std::string json_line;

    while (std::getline(infile, json_line)) {
        nlohmann::json document = nlohmann::json::parse(json_line);
        Option<nlohmann::json> add_op = coll1->add(document.dump());
        ASSERT_TRUE(add_op.ok());
    }

    infile.close();

    query_fields = {"starring"};
    std::vector<std::string> facets;

    // check default no specific dirty values option is sent for a collection that has schema detection enabled
    std::string dirty_values;
    ASSERT_EQ(DIRTY_VALUES::COERCE_OR_REJECT, coll1->parse_dirty_values_option(dirty_values));

    dirty_values = "coerce_or_reject";
    ASSERT_EQ(DIRTY_VALUES::COERCE_OR_REJECT, coll1->parse_dirty_values_option(dirty_values));

    dirty_values = "COERCE_OR_DROP";
    ASSERT_EQ(DIRTY_VALUES::COERCE_OR_DROP, coll1->parse_dirty_values_option(dirty_values));

    dirty_values = "reject";
    ASSERT_EQ(DIRTY_VALUES::REJECT, coll1->parse_dirty_values_option(dirty_values));

    dirty_values = "DROP";
    ASSERT_EQ(DIRTY_VALUES::DROP, coll1->parse_dirty_values_option(dirty_values));

    // same should succeed when verbatim filter is made
    auto results = coll1->search("will", query_fields, "", facets, sort_fields, {0}, 10, 1, FREQUENCY, {false}).get();

    ASSERT_EQ(2, results["hits"].size());
    ASSERT_EQ(2, results["found"].get<size_t>());

    ASSERT_STREQ("1", results["hits"][0]["document"]["id"].get<std::string>().c_str());
    ASSERT_STREQ("0", results["hits"][1]["document"]["id"].get<std::string>().c_str());

    results = coll1->search("chris", {"cast"}, "", facets, sort_fields, {0}, 10, 1, FREQUENCY, {false}).get();

    ASSERT_EQ(4, results["hits"].size());
    ASSERT_EQ(4, results["found"].get<size_t>());

    ASSERT_STREQ("6", results["hits"][0]["document"]["id"].get<std::string>().c_str());
    ASSERT_STREQ("8", results["hits"][1]["document"]["id"].get<std::string>().c_str());
    ASSERT_STREQ("1", results["hits"][2]["document"]["id"].get<std::string>().c_str());
    ASSERT_STREQ("7", results["hits"][3]["document"]["id"].get<std::string>().c_str());

    // reject field with a different type than already inferred type
    // default for `index_all_fields` is `DIRTY_FIELD_COERCE_IGNORE`

    // unable to coerce
    auto doc_json = R"({"cast":"William Barnes","points":63,"starring":"Will Ferrell",
                        "starring_facet":"Will Ferrell","title":"Anchorman 2: The Legend Continues"})";

    Option<nlohmann::json> add_op = coll1->add(doc_json);
    ASSERT_FALSE(add_op.ok());
    ASSERT_STREQ("Field `cast` must be an array.", add_op.error().c_str());

    // coerce integer to string
    doc_json = R"({"cast": ["William Barnes"],"points": 63, "starring":"Will Ferrell",
                        "starring_facet":"Will Ferrell","title": 300})";

    add_op = coll1->add(doc_json);
    ASSERT_TRUE(add_op.ok());

    results = coll1->search("300", {"title"}, "", {}, sort_fields, {0}, 10, 1, FREQUENCY, {false}).get();
    ASSERT_EQ(1, results["hits"].size());
    ASSERT_STREQ("300", results["hits"][0]["document"]["title"].get<std::string>().c_str());

    // with dirty values set to `COERCE_OR_DROP`
    // `cast` field should not be indexed into store
    doc_json = R"({"cast":"William Barnes","points":63,"starring":"Will Ferrell",
                    "starring_facet":"Will Ferrell","title":"With bad cast field."})";

    add_op = coll1->add(doc_json, CREATE, "", DIRTY_VALUES::COERCE_OR_DROP);
    ASSERT_TRUE(add_op.ok());

    results = coll1->search("With bad cast field", {"title"}, "", {}, sort_fields, {0}, 10, 1, FREQUENCY, {false}).get();
    ASSERT_EQ(1, results["hits"].size());
    ASSERT_STREQ("With bad cast field.", results["hits"][0]["document"]["title"].get<std::string>().c_str());
    ASSERT_EQ(0, results["hits"][0]["document"].count("cast"));

    // with dirty values set to `DROP`
    // no coercion should happen, `title` field will just be dropped, but record indexed
    doc_json = R"({"cast": ["Jeremy Livingston"],"points":63,"starring":"Will Ferrell",
                    "starring_facet":"Will Ferrell","title": 1200 })";

    add_op = coll1->add(doc_json, CREATE, "", DIRTY_VALUES::DROP);
    ASSERT_TRUE(add_op.ok());

    results = coll1->search("1200", {"title"}, "", {}, sort_fields, {0}, 10, 1, FREQUENCY, {false}).get();
    ASSERT_EQ(0, results["hits"].size());

    results = coll1->search("Jeremy Livingston", {"cast"}, "", {}, sort_fields, {0}, 10, 1, FREQUENCY, {false}).get();
    ASSERT_EQ(1, results["hits"].size());
    ASSERT_EQ(0, results["hits"][0]["document"].count("title"));

    // with dirty values set to `REJECT`
    doc_json = R"({"cast": ["Jeremy Livingston"],"points":63,"starring":"Will Ferrell",
                    "starring_facet":"Will Ferrell","title": 1200 })";

    add_op = coll1->add(doc_json, CREATE, "", DIRTY_VALUES::REJECT);
    ASSERT_FALSE(add_op.ok());
    ASSERT_STREQ("Field `title` must be a string.", add_op.error().c_str());

    // try querying using an non-existing sort field
    sort_fields = { sort_by("not-found", "DESC") };
    auto res_op = coll1->search("*", {}, "", {}, sort_fields, {0}, 10, 1, FREQUENCY, {false});
    ASSERT_FALSE(res_op.ok());
    ASSERT_EQ("Could not find a field named `not-found` in the schema for sorting.", res_op.error());

    collectionManager.drop_collection("coll1");
}

TEST_F(CollectionAllFieldsTest, CoerceDynamicStringField) {
    Collection *coll1;

    std::vector<field> fields = {field("title", field_types::STRING, true),
                                 field(".*_name", "string", true, true),};

    coll1 = collectionManager.get_collection("coll1").get();
    if (coll1 == nullptr) {
        coll1 = collectionManager.create_collection("coll1", 1, fields, "", 0, "").get();
    }

    std::string dirty_values;
    ASSERT_EQ(DIRTY_VALUES::COERCE_OR_REJECT, coll1->parse_dirty_values_option(dirty_values));

    collectionManager.drop_collection("coll1");
}

TEST_F(CollectionAllFieldsTest, HandleArrayTypes) {
    Collection *coll1;

    coll1 = collectionManager.get_collection("coll1").get();
    if(coll1 == nullptr) {
        coll1 = collectionManager.create_collection("coll1", 1, {}, "", 0, field_types::AUTO).get();
    }

    nlohmann::json doc;
    doc["title"] = "FIRST";
    doc["int_values"] = {1, 2};

    Option<nlohmann::json> add_op = coll1->add(doc.dump(), CREATE, "0");
    ASSERT_TRUE(add_op.ok());

    // coercion of string -> int

    doc["int_values"] = {"3"};

    add_op = coll1->add(doc.dump(), UPDATE, "0");
    ASSERT_TRUE(add_op.ok());

    // bad array type value should be dropped when stored

    doc["title"] = "SECOND";
    doc["int_values"] = {{3}};
    add_op = coll1->add(doc.dump(), CREATE, "", DIRTY_VALUES:: DROP);
    ASSERT_TRUE(add_op.ok());

    auto results = coll1->search("second", {"title"}, "", {}, sort_fields, {0}, 10, 1, FREQUENCY, {false}).get();
    ASSERT_EQ(1, results["hits"].size());

    // check that the "bad" value does not exists in the stored document
    ASSERT_EQ(1, results["hits"][0]["document"].count("int_values"));
    ASSERT_EQ(0, results["hits"][0]["document"]["int_values"].size());

    // bad array type should follow coercion rules
    add_op = coll1->add(doc.dump(), CREATE, "", DIRTY_VALUES::REJECT);
    ASSERT_FALSE(add_op.ok());
    ASSERT_EQ("Field `int_values` must be an array of int64.", add_op.error());

    // non array field should be handled as per coercion rule
    doc["title"] = "THIRD";
    doc["int_values"] = 3;
    add_op = coll1->add(doc.dump(), CREATE, "", DIRTY_VALUES::REJECT);
    ASSERT_FALSE(add_op.ok());
    ASSERT_EQ("Field `int_values` must be an array.", add_op.error());

    add_op = coll1->add(doc.dump(), CREATE, "", DIRTY_VALUES::COERCE_OR_DROP);
    ASSERT_TRUE(add_op.ok());
    results = coll1->search("third", {"title"}, "", {}, sort_fields, {0}, 10, 1, FREQUENCY, {false}).get();
    ASSERT_EQ(1, results["hits"].size());
    ASSERT_EQ(0, results["hits"][0]["document"].count("int_values"));

    collectionManager.drop_collection("coll1");
}

TEST_F(CollectionAllFieldsTest, NonOptionalFieldShouldNotBeDropped) {
    Collection *coll1;

    std::vector<field> fields = {
        field("points", field_types::INT32, false, false)
    };

    coll1 = collectionManager.get_collection("coll1").get();
    if (coll1 == nullptr) {
        coll1 = collectionManager.create_collection("coll1", 1, fields, "", 0).get();
    }

    nlohmann::json doc;
    doc["title"] = "FIRST";
    doc["points"] = {100};

    Option<nlohmann::json> add_op = coll1->add(doc.dump(), CREATE, "0", DIRTY_VALUES::DROP);
    ASSERT_FALSE(add_op.ok());
    ASSERT_EQ("Field `points` must be an int32.", add_op.error());

    add_op = coll1->add(doc.dump(), CREATE, "0", DIRTY_VALUES::COERCE_OR_DROP);
    ASSERT_FALSE(add_op.ok());
    ASSERT_EQ("Field `points` must be an int32.", add_op.error());

    collectionManager.drop_collection("coll1");
}

TEST_F(CollectionAllFieldsTest, ShouldBeAbleToUpdateSchemaDetectedDocs) {
    Collection *coll1;

    std::vector<field> fields = {

    };

    coll1 = collectionManager.get_collection("coll1").get();
    if (coll1 == nullptr) {
        coll1 = collectionManager.create_collection("coll1", 4, fields, "", 0, field_types::AUTO).get();
    }

    nlohmann::json doc;
    doc["title"] = "FIRST";
    doc["scores"] = {100, 200, 300};

    Option<nlohmann::json> add_op = coll1->add(doc.dump(), CREATE, "0", DIRTY_VALUES::REJECT);
    ASSERT_TRUE(add_op.ok());

    // now update both values and reinsert
    doc["title"] = "SECOND";
    doc["scores"] = {100, 250, "300", 400};

    add_op = coll1->add(doc.dump(), UPDATE, "0", DIRTY_VALUES::COERCE_OR_DROP);
    ASSERT_TRUE(add_op.ok());

    auto results = coll1->search("second", {"title"}, "", {}, {}, {0}, 10, 1, FREQUENCY, {false}).get();

    ASSERT_EQ(1, results["hits"].size());
    ASSERT_EQ("SECOND", results["hits"][0]["document"]["title"].get<std::string>());
    ASSERT_EQ(4, results["hits"][0]["document"]["scores"].size());

    ASSERT_EQ(100, results["hits"][0]["document"]["scores"][0].get<size_t>());
    ASSERT_EQ(250, results["hits"][0]["document"]["scores"][1].get<size_t>());
    ASSERT_EQ(300, results["hits"][0]["document"]["scores"][2].get<size_t>());
    ASSERT_EQ(400, results["hits"][0]["document"]["scores"][3].get<size_t>());

    // insert multiple docs at the same time
    const size_t NUM_DOCS = 20;
    std::vector<std::string> json_lines;

    for(size_t i = 0; i < NUM_DOCS; i++) {
        const std::string &i_str = std::to_string(i);
        doc["title"] = std::string("upserted ") + std::to_string(StringUtils::hash_wy(i_str.c_str(), i_str.size()));
        doc["scores"] = {i};
        doc["max"] = i;
        doc["id"] = std::to_string(i+10);

        json_lines.push_back(doc.dump());
    }

    nlohmann::json insert_doc;
    auto res = coll1->add_many(json_lines, insert_doc, UPSERT);
    ASSERT_TRUE(res["success"].get<bool>());

    // now we will replace all `max` values with the same value and assert that
    json_lines.clear();
    insert_doc.clear();

    for(size_t i = 0; i < NUM_DOCS; i++) {
        const std::string &i_str = std::to_string(i);
        doc.clear();
        doc["title"] = std::string("updated ") + std::to_string(StringUtils::hash_wy(i_str.c_str(), i_str.size()));
        doc["scores"] = {1000, 2000};
        doc["max"] = 2000;
        doc["id"] = std::to_string(i+10);

        json_lines.push_back(doc.dump());
    }

    res = coll1->add_many(json_lines, insert_doc, UPDATE);
    ASSERT_TRUE(res["success"].get<bool>());

    results = coll1->search("updated", {"title"}, "", {}, {}, {0}, 50, 1, FREQUENCY, {false}).get();
    ASSERT_EQ(20, results["hits"].size());

    for(auto& hit: results["hits"]) {
        ASSERT_EQ(2000, hit["document"]["max"].get<int>());
        ASSERT_EQ(2, hit["document"]["scores"].size());
        ASSERT_EQ(1000, hit["document"]["scores"][0].get<int>());
        ASSERT_EQ(2000, hit["document"]["scores"][1].get<int>());
    }

    collectionManager.drop_collection("coll1");
}

TEST_F(CollectionAllFieldsTest, StringifyAllValues) {
    Collection *coll1;

    coll1 = collectionManager.get_collection("coll1").get();
    if (coll1 == nullptr) {
        coll1 = collectionManager.create_collection("coll1", 1, {}, "", 0, "string*").get();
    }

    nlohmann::json doc;
    doc["title"] = "FIRST";
    doc["int_values"] = {1, 2};

    Option<nlohmann::json> add_op = coll1->add(doc.dump(), CREATE, "0");
    ASSERT_TRUE(add_op.ok());
    auto added_doc = add_op.get();

    auto schema = coll1->get_fields();

    ASSERT_EQ("int_values", schema[0].name);
    ASSERT_EQ(field_types::STRING_ARRAY, schema[0].type);

    ASSERT_EQ("title", schema[1].name);
    ASSERT_EQ(field_types::STRING, schema[1].type);

    ASSERT_EQ("1", added_doc["int_values"][0].get<std::string>());
    ASSERT_EQ("2", added_doc["int_values"][1].get<std::string>());

    auto results = coll1->search("first", {"title"}, "", {}, sort_fields, {0}, 10, 1, FREQUENCY, {false}).get();
    ASSERT_EQ(1, results["hits"].size());
    ASSERT_EQ("FIRST", results["hits"][0]["document"]["title"].get<std::string>());

    ASSERT_EQ(1, results["hits"][0]["document"].count("int_values"));
    ASSERT_EQ(2, results["hits"][0]["document"]["int_values"].size());
    ASSERT_EQ("1", results["hits"][0]["document"]["int_values"][0].get<std::string>());
    ASSERT_EQ("2", results["hits"][0]["document"]["int_values"][1].get<std::string>());

    // try with DROP
    doc["title"] = "SECOND";
    add_op = coll1->add(doc.dump(), CREATE, "", DIRTY_VALUES::DROP);
    ASSERT_TRUE(add_op.ok());

    results = coll1->search("second", {"title"}, "", {}, sort_fields, {0}, 10, 1, FREQUENCY, {false}).get();
    ASSERT_EQ(1, results["hits"].size());
    ASSERT_EQ("SECOND", results["hits"][0]["document"]["title"].get<std::string>());
    ASSERT_EQ(1, results["hits"][0]["document"].count("int_values"));
    ASSERT_EQ(0, results["hits"][0]["document"]["int_values"].size());  // since both array values are dropped

    // try with REJECT
    doc["title"] = "THIRD";
    add_op = coll1->add(doc.dump(), CREATE, "", DIRTY_VALUES::REJECT);
    ASSERT_FALSE(add_op.ok());
    ASSERT_EQ("Field `int_values` must be an array of string.", add_op.error());

    // singular field coercion
    doc["int_values"] = {"100"};
    doc["single_int"] = 100;
    doc["title"] = "FOURTH";

    add_op = coll1->add(doc.dump(), CREATE, "", DIRTY_VALUES::REJECT);
    ASSERT_FALSE(add_op.ok());
    ASSERT_EQ("Field `single_int` must be a string.", add_op.error());

    // try with empty array
    doc["title"] = "FIFTH";
    doc["int_values"] = {"100"};
    doc["int_values_2"] = nlohmann::json::array();
    doc["single_int"] = "200";

    add_op = coll1->add(doc.dump(), CREATE, "", DIRTY_VALUES::REJECT);
    ASSERT_TRUE(add_op.ok());

    collectionManager.drop_collection("coll1");
}

TEST_F(CollectionAllFieldsTest, IntegerAllValues) {
    Collection *coll1;

    coll1 = collectionManager.get_collection("coll1").get();
    if (coll1 == nullptr) {
        coll1 = collectionManager.create_collection("coll1", 1, {}, "", 0, "int32").get();
    }

    nlohmann::json doc;
    doc["age"] = 100;
    doc["year"] = 2000;

    Option<nlohmann::json> add_op = coll1->add(doc.dump(), CREATE, "0");
    ASSERT_TRUE(add_op.ok());
    auto added_doc = add_op.get();

    auto results = coll1->search("*", {}, "", {}, sort_fields, {0}, 10, 1, FREQUENCY, {false}).get();
    ASSERT_EQ(1, results["hits"].size());

    // try with DROP
    doc["age"] = "SECOND";
    add_op = coll1->add(doc.dump(), CREATE, "", DIRTY_VALUES::DROP);
    ASSERT_TRUE(add_op.ok());

    results = coll1->search("*", {}, "", {}, sort_fields, {0}, 10, 1, FREQUENCY, {false}).get();
    ASSERT_EQ(2, results["hits"].size());

    // try with REJECT
    doc["age"] = "THIRD";
    add_op = coll1->add(doc.dump(), CREATE, "", DIRTY_VALUES::REJECT);
    ASSERT_FALSE(add_op.ok());
    ASSERT_EQ("Field `age` must be an int32.", add_op.error());

    // try with coerce_or_reject
    add_op = coll1->add(doc.dump(), CREATE, "", DIRTY_VALUES::COERCE_OR_REJECT);
    ASSERT_FALSE(add_op.ok());
    ASSERT_EQ("Field `age` must be an int32.", add_op.error());

    // try with coerce_or_drop
    doc["age"] = "FOURTH";
    add_op = coll1->add(doc.dump(), CREATE, "66", DIRTY_VALUES::COERCE_OR_DROP);
    ASSERT_TRUE(add_op.ok());

    collectionManager.drop_collection("coll1");
}

TEST_F(CollectionAllFieldsTest, SearchStringifiedField) {
    Collection *coll1;

    std::vector<field> fields = {field("title", field_types::STRING, true),
                                 field("department", "string*", true, true),
                                 field(".*_name", "string*", true, true),};

    coll1 = collectionManager.get_collection("coll1").get();
    if (coll1 == nullptr) {
        const Option<Collection*> &coll_op = collectionManager.create_collection("coll1", 1, fields, "", 0, "");
        ASSERT_TRUE(coll_op.ok());
        coll1 = coll_op.get();
    }

    nlohmann::json doc;
    doc["title"] = "FIRST";
    doc["department"] = "ENGINEERING";
    doc["company_name"] = "Stark Inc.";

    Option<nlohmann::json> add_op = coll1->add(doc.dump(), CREATE, "0");
    ASSERT_TRUE(add_op.ok());

    // department field's type must be "solidified" to an actual type

    auto schema = coll1->get_fields();
    ASSERT_EQ("department", schema[4].name);
    ASSERT_EQ(field_types::STRING, schema[4].type);

    auto results_op = coll1->search("stark", {"company_name"}, "", {}, sort_fields, {0}, 10, 1, FREQUENCY, {false});
    ASSERT_TRUE(results_op.ok());
    ASSERT_EQ(1, results_op.get()["hits"].size());

    results_op = coll1->search("engineering", {"department"}, "", {}, sort_fields, {0}, 10, 1, FREQUENCY, {false});
    ASSERT_TRUE(results_op.ok());
    ASSERT_EQ(1, results_op.get()["hits"].size());

    collectionManager.drop_collection("coll1");
}

TEST_F(CollectionAllFieldsTest, StringSingularAllValues) {
    Collection *coll1;

    coll1 = collectionManager.get_collection("coll1").get();
    if (coll1 == nullptr) {
        coll1 = collectionManager.create_collection("coll1", 1, {}, "", 0, "string").get();
    }

    nlohmann::json doc;
    doc["title"] = "FIRST";
    doc["int_values"] = {1, 2};

    Option<nlohmann::json> add_op = coll1->add(doc.dump(), CREATE, "0");
    ASSERT_FALSE(add_op.ok());
    ASSERT_EQ("Field `int_values` must be a string.", add_op.error());

    doc["int_values"] = 123;

    add_op = coll1->add(doc.dump(), CREATE, "0");
    ASSERT_TRUE(add_op.ok());

    auto added_doc = add_op.get();

    ASSERT_EQ("FIRST", added_doc["title"].get<std::string>());
    ASSERT_EQ("123", added_doc["int_values"].get<std::string>());

    auto results = coll1->search("first", {"title"}, "", {}, sort_fields, {0}, 10, 1, FREQUENCY, {false}).get();
    ASSERT_EQ(1, results["hits"].size());
    ASSERT_EQ("FIRST", results["hits"][0]["document"]["title"].get<std::string>());
    ASSERT_EQ("123", results["hits"][0]["document"]["int_values"].get<std::string>());

    collectionManager.drop_collection("coll1");
}

TEST_F(CollectionAllFieldsTest, UpdateOfDocumentsInAutoMode) {
    Collection *coll1;

    coll1 = collectionManager.get_collection("coll1").get();
    if (coll1 == nullptr) {
        coll1 = collectionManager.create_collection("coll1", 1, {}, "", 0, field_types::AUTO).get();
    }

    nlohmann::json doc;
    doc["title"]  = "FIRST";
    doc["single_float"]  = 50.50;

    auto add_op = coll1->add(doc.dump(), CREATE, "0", DIRTY_VALUES::COERCE_OR_REJECT);
    ASSERT_TRUE(add_op.ok());

    // try updating a value
    nlohmann::json update_doc;
    update_doc["single_float"]  = "123";

    add_op = coll1->add(update_doc.dump(), UPDATE, "0", DIRTY_VALUES::COERCE_OR_REJECT);
    ASSERT_TRUE(add_op.ok());

    collectionManager.drop_collection("coll1");
}

TEST_F(CollectionAllFieldsTest, NormalFieldWithAutoType) {
    Collection *coll1;

    std::vector<field> fields = {
        field("city", field_types::AUTO, true, true),
        field("publication_year", field_types::AUTO, true, true),
    };

    coll1 = collectionManager.get_collection("coll1").get();
    if (coll1 == nullptr) {
        auto coll_op = collectionManager.create_collection("coll1", 1, fields, "", 0, field_types::AUTO);
        ASSERT_TRUE(coll_op.ok());
        coll1 = coll_op.get();
    }

    nlohmann::json doc;
    doc["title"]  = "FIRST";
    doc["city"]  = "Austin";
    doc["publication_year"]  = 2010;

    auto add_op = coll1->add(doc.dump(), CREATE, "0", DIRTY_VALUES::COERCE_OR_REJECT);
    ASSERT_TRUE(add_op.ok());

    auto res_op = coll1->search("austin", {"city"}, "publication_year: 2010", {}, sort_fields, {0}, 10, 1, FREQUENCY, {false});
    ASSERT_TRUE(res_op.ok());
    auto results = res_op.get();
    ASSERT_EQ(1, results["hits"].size());

    auto schema = coll1->get_fields();
    ASSERT_EQ("city", schema[2].name);
    ASSERT_EQ(field_types::STRING, schema[2].type);

    ASSERT_EQ("publication_year", schema[3].name);
    ASSERT_EQ(field_types::INT64, schema[3].type);

    collectionManager.drop_collection("coll1");
}

TEST_F(CollectionAllFieldsTest, JsonFieldsToFieldsConversion) {
    nlohmann::json fields_json = nlohmann::json::array();
    nlohmann::json all_field;
    all_field[fields::name] = ".*";
    all_field[fields::type] = "string*";
    fields_json.emplace_back(all_field);

    std::string fallback_field_type;
    std::vector<field> fields;

    auto parse_op = field::json_fields_to_fields(false, fields_json, fallback_field_type, fields);

    ASSERT_TRUE(parse_op.ok());
    ASSERT_EQ(1, fields.size());
    ASSERT_EQ("string*", fallback_field_type);
    ASSERT_EQ(true, fields[0].optional);
    ASSERT_EQ(false, fields[0].facet);
    ASSERT_EQ(".*", fields[0].name);
    ASSERT_EQ("string*", fields[0].type);
    ASSERT_FALSE(fields[0].track_missing_values);

    fields_json[0][fields::track_missing_values] = true;
    fields.clear();
    parse_op = field::json_fields_to_fields(false, fields_json, fallback_field_type, fields);

    ASSERT_TRUE(parse_op.ok());
    ASSERT_TRUE(fields[0].track_missing_values);

    // non-wildcard string* field should be treated as optional by default
    fields_json = nlohmann::json::array();
    nlohmann::json string_star_field;
    string_star_field[fields::name] = "title";
    string_star_field[fields::type] = "string*";
    fields_json.emplace_back(string_star_field);
    fields.clear();

    parse_op = field::json_fields_to_fields(false, fields_json, fallback_field_type, fields);
    ASSERT_TRUE(parse_op.ok());
    ASSERT_EQ(true, fields[0].optional);

    fields_json = nlohmann::json::array();
    fields_json.emplace_back(all_field);

    // reject when you try to set optional to false or facet to true
    fields_json[0][fields::optional] = false;
    parse_op = field::json_fields_to_fields(false, fields_json, fallback_field_type, fields);

    ASSERT_FALSE(parse_op.ok());
    ASSERT_EQ("Field `.*` must be an optional field.", parse_op.error());

    fields_json[0][fields::optional] = true;
    fields_json[0][fields::facet] = true;
    parse_op = field::json_fields_to_fields(false, fields_json, fallback_field_type, fields);

    ASSERT_FALSE(parse_op.ok());
    ASSERT_EQ("Field `.*` cannot be a facet field.", parse_op.error());

    fields_json[0][fields::facet] = false;

    // can have only one ".*" field
    fields_json.emplace_back(all_field);

    parse_op = field::json_fields_to_fields(false, fields_json, fallback_field_type, fields);

    ASSERT_FALSE(parse_op.ok());
    ASSERT_EQ("There can be only one field named `.*`.", parse_op.error());

    // try with the `auto` type
    fields_json.clear();
    fields.clear();
    all_field[fields::type] = "auto";
    fields_json.emplace_back(all_field);

    parse_op = field::json_fields_to_fields(false, fields_json, fallback_field_type, fields);
    ASSERT_TRUE(parse_op.ok());
    ASSERT_EQ("auto", fields[0].type);

    // try with locale on a regular field
    fields_json.clear();
    fields.clear();
    all_field[fields::type] = "string";
    all_field[fields::name] = "title";
    all_field[fields::locale] = "ja";
    fields_json.emplace_back(all_field);

    parse_op = field::json_fields_to_fields(false, fields_json, fallback_field_type, fields);
    ASSERT_TRUE(parse_op.ok());
    ASSERT_EQ("ja", fields[0].locale);

    // try with locale on fallback field
    fields_json.clear();
    fields.clear();
    all_field[fields::type] = "string";
    all_field[fields::name] = ".*";
    all_field[fields::locale] = "ko";
    fields_json.emplace_back(all_field);

    parse_op = field::json_fields_to_fields(false, fields_json, fallback_field_type, fields);
    ASSERT_TRUE(parse_op.ok());
    ASSERT_EQ("ko", fields[0].locale);
}

TEST_F(CollectionAllFieldsTest, VectorDistanceValidation) {
    std::string fallback_field_type;
    std::vector<field> fields;

    // valid `vec_dist` with zero `num_dim` is accepted
    // (zero is parsed from JSON so that it is unsigned, like in an API request)
    auto fields_json = R"([{"name": "value", "type": "string", "num_dim": 0, "vec_dist": "ip"}])"_json;
    auto parse_op = field::json_fields_to_fields(false, fields_json, fallback_field_type, fields);

    ASSERT_TRUE(parse_op.ok());
    ASSERT_EQ(0, fields[0].num_dim);
    ASSERT_EQ(ip, fields[0].vec_dist);

    // invalid `vec_dist` must be rejected even when `num_dim` is 0
    for(const auto& type: {"string", "float[]"}) {
        fields_json = R"([{"name": "value", "num_dim": 0, "vec_dist": "invalid"}])"_json;
        fields_json[0]["type"] = type;
        fields.clear();
        parse_op = field::json_fields_to_fields(false, fields_json, fallback_field_type, fields);

        ASSERT_FALSE(parse_op.ok());
        ASSERT_EQ(400, parse_op.code());
        ASSERT_EQ("Property `vec_dist` is invalid.", parse_op.error());

        fields_json = R"([{"name": "value", "num_dim": 0, "vec_dist": 123}])"_json;
        fields_json[0]["type"] = type;
        fields.clear();
        parse_op = field::json_fields_to_fields(false, fields_json, fallback_field_type, fields);

        ASSERT_FALSE(parse_op.ok());
        ASSERT_EQ(400, parse_op.code());
        ASSERT_EQ("Property `vec_dist` must be a string.", parse_op.error());
    }

    // without `num_dim`, `vec_dist` is reset to the default as before
    fields_json = R"([{"name": "value", "type": "string", "vec_dist": "invalid"}])"_json;
    fields.clear();
    parse_op = field::json_fields_to_fields(false, fields_json, fallback_field_type, fields);

    ASSERT_TRUE(parse_op.ok());
    ASSERT_EQ(0, fields[0].num_dim);
    ASSERT_EQ(cosine, fields[0].vec_dist);

    // vector fields
    fields_json = R"([{"name": "vec", "type": "float[]", "num_dim": 3, "vec_dist": "invalid"}])"_json;
    fields.clear();
    parse_op = field::json_fields_to_fields(false, fields_json, fallback_field_type, fields);

    ASSERT_FALSE(parse_op.ok());
    ASSERT_EQ("Property `vec_dist` is invalid.", parse_op.error());

    fields_json = R"([{"name": "vec", "type": "float[]", "num_dim": 3, "vec_dist": "ip"}])"_json;
    fields.clear();
    parse_op = field::json_fields_to_fields(false, fields_json, fallback_field_type, fields);

    ASSERT_TRUE(parse_op.ok());
    ASSERT_EQ(3, fields[0].num_dim);
    ASSERT_EQ(ip, fields[0].vec_dist);

    fields_json = R"([{"name": "vec", "type": "float[]", "num_dim": 3}])"_json;
    fields.clear();
    parse_op = field::json_fields_to_fields(false, fields_json, fallback_field_type, fields);

    ASSERT_TRUE(parse_op.ok());
    ASSERT_EQ(cosine, fields[0].vec_dist);
}

TEST_F(CollectionAllFieldsTest, InvalidVectorDistanceOnCreateAndAlter) {
    nlohmann::json schema = R"({
        "name": "coll1",
        "fields": [
            {"name": "title", "type": "string"},
            {"name": "value", "type": "string", "num_dim": 0, "vec_dist": "invalid"}
        ]
    })"_json;

    auto coll_op = collectionManager.create_collection(schema);
    ASSERT_FALSE(coll_op.ok());
    ASSERT_EQ(400, coll_op.code());
    ASSERT_EQ("Property `vec_dist` is invalid.", coll_op.error());
    ASSERT_EQ(nullptr, collectionManager.get_collection("coll1"));

    schema = R"({
        "name": "coll1",
        "fields": [
            {"name": "title", "type": "string"}
        ]
    })"_json;

    coll_op = collectionManager.create_collection(schema);
    ASSERT_TRUE(coll_op.ok());
    Collection *coll1 = coll_op.get();

    auto alter_schema = R"({
        "fields": [
            {"name": "value", "type": "string", "num_dim": 0, "vec_dist": "invalid"}
        ]
    })"_json;

    auto alter_op = coll1->alter(alter_schema);
    ASSERT_FALSE(alter_op.ok());
    ASSERT_EQ(400, alter_op.code());
    ASSERT_EQ("Property `vec_dist` is invalid.", alter_op.error());
    ASSERT_EQ(1, coll1->get_fields().size());

    alter_schema = R"({
        "fields": [
            {"name": "value", "type": "string", "num_dim": 0, "vec_dist": 123}
        ]
    })"_json;

    alter_op = coll1->alter(alter_schema);
    ASSERT_FALSE(alter_op.ok());
    ASSERT_EQ(400, alter_op.code());
    ASSERT_EQ("Property `vec_dist` must be a string.", alter_op.error());
    ASSERT_EQ(1, coll1->get_fields().size());

    alter_schema = R"({
        "fields": [
            {"name": "value", "type": "string", "num_dim": 0, "vec_dist": "ip"}
        ]
    })"_json;

    alter_op = coll1->alter(alter_schema);
    ASSERT_TRUE(alter_op.ok());
    ASSERT_EQ(2, coll1->get_fields().size());
}

TEST_F(CollectionAllFieldsTest, WildcardFacetFieldsOnAutoSchema) {
    Collection *coll1;

    std::vector<field> fields = {field("title", field_types::STRING, true),
                                 field(".*_name", field_types::STRING, true, true),};

    coll1 = collectionManager.get_collection("coll1").get();
    if (coll1 == nullptr) {
        coll1 = collectionManager.create_collection("coll1", 1, fields, "", 0, field_types::AUTO).get();
    }

    nlohmann::json doc;
    doc["title"]  = "Org";
    doc["org_name"]  = "Amazon";

    auto add_op = coll1->add(doc.dump(), CREATE);
    ASSERT_TRUE(add_op.ok());

    doc["title"]  = "Org";
    doc["org_name"]  = "Walmart";

    add_op = coll1->add(doc.dump(), CREATE);
    ASSERT_TRUE(add_op.ok());

    auto results = coll1->search("org", {"title"}, "", {"org_name"}, sort_fields, {0}, 10, 1, FREQUENCY, {false}).get();

    ASSERT_EQ(2, results["hits"].size());
    ASSERT_EQ("Walmart", results["hits"][0]["document"]["org_name"].get<std::string>());
    ASSERT_EQ("Amazon", results["hits"][1]["document"]["org_name"].get<std::string>());

    ASSERT_EQ("Amazon", results["facet_counts"][0]["counts"][0]["value"].get<std::string>());
    ASSERT_EQ(1, (int) results["facet_counts"][0]["counts"][0]["count"]);

    ASSERT_EQ("Walmart", results["facet_counts"][0]["counts"][1]["value"].get<std::string>());
    ASSERT_EQ(1, (int) results["facet_counts"][0]["counts"][1]["count"]);

    // add another type of .*_name field

    doc.clear();
    doc["title"]  = "Company";
    doc["company_name"]  = "Stark";

    add_op = coll1->add(doc.dump(), CREATE);
    ASSERT_TRUE(add_op.ok());

    results = coll1->search("*", {"title"}, "", {"company_name", "org_name"}, sort_fields, {0}, 10, 1, FREQUENCY, {false}).get();
    ASSERT_EQ(3, results["hits"].size());

    ASSERT_EQ("company_name", results["facet_counts"][0]["field_name"].get<std::string>());
    ASSERT_EQ(1, results["facet_counts"][0]["counts"].size());
    ASSERT_EQ("Stark", results["facet_counts"][0]["counts"][0]["value"].get<std::string>());
    ASSERT_EQ(1, (int) results["facet_counts"][0]["counts"][0]["count"]);

    ASSERT_EQ("org_name", results["facet_counts"][1]["field_name"].get<std::string>());
    ASSERT_EQ(2, results["facet_counts"][1]["counts"].size());
    ASSERT_EQ("Amazon", results["facet_counts"][1]["counts"][0]["value"].get<std::string>());
    ASSERT_EQ(1, (int) results["facet_counts"][1]["counts"][0]["count"]);

    ASSERT_EQ("Walmart", results["facet_counts"][1]["counts"][1]["value"].get<std::string>());
    ASSERT_EQ(1, (int) results["facet_counts"][1]["counts"][1]["count"]);

    collectionManager.drop_collection("coll1");
}

TEST_F(CollectionAllFieldsTest, WildcardFacetFieldsWithAuoFacetFieldType) {
    Collection *coll1;

    std::vector<field> fields = {field("title", field_types::STRING, true),
                                 field(".*_name", field_types::AUTO, true, true),};

    coll1 = collectionManager.get_collection("coll1").get();
    if (coll1 == nullptr) {
        coll1 = collectionManager.create_collection("coll1", 1, fields, "", 0, field_types::AUTO).get();
    }

    nlohmann::json doc;
    doc["title"]  = "Org";
    doc["org_name"]  = "Amazon";
    doc["year_name"]  = 1990;

    auto add_op = coll1->add(doc.dump(), CREATE);
    ASSERT_TRUE(add_op.ok());

    doc["title"]  = "Org";
    doc["org_name"]  = "Walmart";

    add_op = coll1->add(doc.dump(), CREATE);
    ASSERT_TRUE(add_op.ok());

    auto results = coll1->search("org", {"title"}, "", {"org_name"}, sort_fields, {0}, 10, 1, FREQUENCY, {false}).get();

    ASSERT_EQ(2, results["hits"].size());
    ASSERT_EQ("Walmart", results["hits"][0]["document"]["org_name"].get<std::string>());
    ASSERT_EQ("Amazon", results["hits"][1]["document"]["org_name"].get<std::string>());

    ASSERT_EQ("Amazon", results["facet_counts"][0]["counts"][0]["value"].get<std::string>());
    ASSERT_EQ(1, (int) results["facet_counts"][0]["counts"][0]["count"]);

    ASSERT_EQ("Walmart", results["facet_counts"][0]["counts"][1]["value"].get<std::string>());
    ASSERT_EQ(1, (int) results["facet_counts"][0]["counts"][1]["count"]);

    collectionManager.drop_collection("coll1");
}

TEST_F(CollectionAllFieldsTest, WildcardFacetFieldsWithoutAutoSchema) {
    Collection *coll1;

    std::vector<field> fields = {field("title", field_types::STRING, true),
                                 field(".*_name", field_types::STRING, true, true),};

    coll1 = collectionManager.get_collection("coll1").get();
    if (coll1 == nullptr) {
        coll1 = collectionManager.create_collection("coll1", 1, fields, "", 0).get();
    }

    nlohmann::json doc;
    doc["title"]  = "Org";
    doc["org_name"]  = "Amazon";

    auto add_op = coll1->add(doc.dump(), CREATE);
    ASSERT_TRUE(add_op.ok());

    doc["title"]  = "Org";
    doc["org_name"]  = "Walmart";

    add_op = coll1->add(doc.dump(), CREATE);
    ASSERT_TRUE(add_op.ok());

    auto results = coll1->search("org", {"title"}, "", {"org_name"}, sort_fields, {0}, 10, 1, FREQUENCY, {false}).get();

    ASSERT_EQ(2, results["hits"].size());
    ASSERT_EQ("Walmart", results["hits"][0]["document"]["org_name"].get<std::string>());
    ASSERT_EQ("Amazon", results["hits"][1]["document"]["org_name"].get<std::string>());

    ASSERT_EQ("Amazon", results["facet_counts"][0]["counts"][0]["value"].get<std::string>());
    ASSERT_EQ(1, (int) results["facet_counts"][0]["counts"][0]["count"]);

    ASSERT_EQ("Walmart", results["facet_counts"][0]["counts"][1]["value"].get<std::string>());
    ASSERT_EQ(1, (int) results["facet_counts"][0]["counts"][1]["count"]);

    // add another type of .*_name field

    doc.clear();
    doc["title"]  = "Company";
    doc["company_name"]  = "Stark";

    add_op = coll1->add(doc.dump(), CREATE);
    ASSERT_TRUE(add_op.ok());

    results = coll1->search("*", {"title"}, "", {"company_name", "org_name"}, sort_fields, {0}, 10, 1, FREQUENCY, {false}).get();
    ASSERT_EQ(3, results["hits"].size());

    ASSERT_EQ("company_name", results["facet_counts"][0]["field_name"].get<std::string>());
    ASSERT_EQ(1, results["facet_counts"][0]["counts"].size());
    ASSERT_EQ("Stark", results["facet_counts"][0]["counts"][0]["value"].get<std::string>());
    ASSERT_EQ(1, (int) results["facet_counts"][0]["counts"][0]["count"]);

    ASSERT_EQ("org_name", results["facet_counts"][1]["field_name"].get<std::string>());
    ASSERT_EQ(2, results["facet_counts"][1]["counts"].size());
    ASSERT_EQ("Amazon", results["facet_counts"][1]["counts"][0]["value"].get<std::string>());
    ASSERT_EQ(1, (int) results["facet_counts"][1]["counts"][0]["count"]);

    ASSERT_EQ("Walmart", results["facet_counts"][1]["counts"][1]["value"].get<std::string>());
    ASSERT_EQ(1, (int) results["facet_counts"][1]["counts"][1]["count"]);

    // Don't allow auto detection of schema when AUTO mode is not chosen
    doc["description"]  = "Stark company.";
    add_op = coll1->add(doc.dump(), CREATE);
    ASSERT_TRUE(add_op.ok());

    auto res_op = coll1->search("*", {"description"}, "", {}, sort_fields, {0}, 10, 1, FREQUENCY, {false});
    ASSERT_FALSE(res_op.ok());
    ASSERT_EQ("Could not find a field named `description` in the schema.", res_op.error());

    collectionManager.drop_collection("coll1");
}

TEST_F(CollectionAllFieldsTest, RegexpExplicitFieldTypeCoercion) {
    Collection *coll1;

    std::vector<field> fields = {field("title", field_types::STRING, true),
                                 field("i.*", field_types::INT32, false, true),
                                 field("s.*", field_types::STRING, false, true),
                                 field("a.*", field_types::STRING_ARRAY, false, true),
                                 field("nullsa.*", field_types::STRING_ARRAY, false, true),
                                 field("num.*", "string*", false, true),};

    coll1 = collectionManager.get_collection("coll1").get();
    if (coll1 == nullptr) {
        coll1 = collectionManager.create_collection("coll1", 1, fields, "", 0).get();
    }

    nlohmann::json doc;
    doc["title"]  = "Rand Building";
    doc["i_age"]  = "28";
    doc["s_name"]  = nullptr;
    doc["a_name"]  = {};
    doc["nullsa"]  = nullptr;
    doc["num_employees"] = 28;

    // should coerce while retaining expected type

    auto add_op = coll1->add(doc.dump(), CREATE);
    ASSERT_TRUE(add_op.ok());

    auto schema = coll1->get_fields();

    ASSERT_EQ("a_name", schema[6].name);
    ASSERT_EQ(field_types::STRING_ARRAY, schema[6].type);

    ASSERT_EQ("i_age", schema[7].name);
    ASSERT_EQ(field_types::INT32, schema[7].type);

    ASSERT_EQ("nullsa", schema[8].name);
    ASSERT_EQ(field_types::STRING_ARRAY, schema[8].type);

    // num_employees field's type must be "solidified" to an actual type
    ASSERT_EQ("num_employees", schema[9].name);
    ASSERT_EQ(field_types::STRING, schema[9].type);

    ASSERT_EQ("s_name", schema[10].name);
    ASSERT_EQ(field_types::STRING, schema[10].type);

    auto results = coll1->search("rand", {"title"}, "i_age: 28", {}, sort_fields, {0}, 10, 1, FREQUENCY, {false}).get();
    ASSERT_EQ(1, results["hits"].size());

    collectionManager.drop_collection("coll1");
}

TEST_F(CollectionAllFieldsTest, DynamicFieldsMustOnlyBeOptional) {
    Collection *coll1;

    std::vector<field> bad_fields = {field("title", field_types::STRING, true),
                                 field(".*_name", field_types::STRING, true, false),};

    auto op = collectionManager.create_collection("coll1", 1, bad_fields, "", 0);
    ASSERT_FALSE(op.ok());
    ASSERT_EQ("Field `.*_name` must be an optional field.", op.error());

    // string* fields should only be optional
    std::vector<field> bad_fields2 = {field("title", field_types::STRING, true),
                                      field("name", "string*", true, false),};

    op = collectionManager.create_collection("coll1", 1, bad_fields2, "", 0);
    ASSERT_FALSE(op.ok());
    ASSERT_EQ("Field `name` must be an optional field.", op.error());

    std::vector<field> fields = {field("title", field_types::STRING, true),
                                 field(".*_name", field_types::STRING, true, true),};

    coll1 = collectionManager.get_collection("coll1").get();
    if (coll1 == nullptr) {
        op = collectionManager.create_collection("coll1", 1, fields, "", 0);
        ASSERT_TRUE(op.ok());
        coll1 = op.get();
    }

    ASSERT_TRUE(coll1->get_dynamic_fields()[".*_name"].optional);

    collectionManager.drop_collection("coll1");
}

TEST_F(CollectionAllFieldsTest, AutoAndStringStarFieldsShouldAcceptNullValues) {
    Collection *coll1;

    std::vector<field> fields = {
        field("foo", "string*", true, true),
        field("buzz", "auto", true, true),
        field("bar.*", "string*", true, true),
        field("baz.*", "auto", true, true),
    };

    coll1 = collectionManager.get_collection("coll1").get();
    if (coll1 == nullptr) {
        auto coll_op = collectionManager.create_collection("coll1", 1, fields, "", 0);
        ASSERT_TRUE(coll_op.ok());
        coll1 = coll_op.get();
    }

    nlohmann::json doc;
    doc["foo"]  = nullptr;
    doc["buzz"]  = nullptr;
    doc["bar_one"]  = nullptr;
    doc["baz_one"]  = nullptr;

    // should allow indexing of null values since all are optional
    auto add_op = coll1->add(doc.dump(), CREATE);
    ASSERT_TRUE(add_op.ok());

    auto res = coll1->search("*", {}, "", {}, sort_fields, {0}, 10, 1, FREQUENCY, {false}).get();
    ASSERT_EQ("0", res["hits"][0]["document"]["id"].get<std::string>());
    ASSERT_EQ(1, res["hits"][0]["document"].size());

    auto schema = coll1->get_fields();
    ASSERT_EQ(4, schema.size());

    doc["foo"]  = {"hello", "world"};
    doc["buzz"]  = 123;
    doc["bar_one"]  = "hello";
    doc["baz_one"]  = true;

    add_op = coll1->add(doc.dump(), CREATE);
    ASSERT_TRUE(add_op.ok());

    schema = coll1->get_fields();
    ASSERT_EQ(8, schema.size());

    ASSERT_EQ("bar_one", schema[4].name);
    ASSERT_EQ(field_types::STRING, schema[4].type);

    ASSERT_EQ("baz_one", schema[5].name);
    ASSERT_EQ(field_types::BOOL, schema[5].type);

    ASSERT_EQ("buzz", schema[6].name);
    ASSERT_EQ(field_types::INT64, schema[6].type);

    ASSERT_EQ("foo", schema[7].name);
    ASSERT_EQ(field_types::STRING_ARRAY, schema[7].type);

    collectionManager.drop_collection("coll1");
}

TEST_F(CollectionAllFieldsTest, BothFallbackAndDynamicFields) {
    Collection *coll1;

    std::vector<field> fields = {field("title", field_types::STRING, true),
                                 field(".*_name", field_types::STRING, false, true),
                                 field(".*_year", field_types::INT32, true, true),
                                 field(".*", field_types::AUTO, false, true)};

    coll1 = collectionManager.get_collection("coll1").get();
    if (coll1 == nullptr) {
        auto op = collectionManager.create_collection("coll1", 1, fields, "", 0, field_types::AUTO);
        ASSERT_TRUE(op.ok());
        coll1 = op.get();
    }

    ASSERT_EQ(4, coll1->get_fields().size());
    ASSERT_EQ(2, coll1->get_dynamic_fields().size());

    ASSERT_TRUE(coll1->get_dynamic_fields().count(".*_name") != 0);
    ASSERT_TRUE(coll1->get_dynamic_fields()[".*_name"].optional);
    ASSERT_FALSE(coll1->get_dynamic_fields()[".*_name"].facet);

    ASSERT_TRUE(coll1->get_dynamic_fields().count(".*_year") != 0);
    ASSERT_TRUE(coll1->get_dynamic_fields()[".*_year"].optional);
    ASSERT_TRUE(coll1->get_dynamic_fields()[".*_year"].facet);

    nlohmann::json doc;
    doc["title"]  = "Amazon Inc.";
    doc["org_name"]  = "Amazon";
    doc["org_year"]  = 1994;
    doc["rand_int"]  = 42;
    doc["rand_str"]  = "fizzbuzz";

    auto add_op = coll1->add(doc.dump(), CREATE);
    ASSERT_TRUE(add_op.ok());

    // org_year should be of type int32
    auto schema = coll1->get_fields();
    ASSERT_EQ("org_year", schema[5].name);
    ASSERT_EQ(field_types::INT32, schema[5].type);

    auto res_op = coll1->search("Amazon", {"org_name"}, "", {"org_name"}, sort_fields, {0}, 10, 1, FREQUENCY, {false});
    ASSERT_FALSE(res_op.ok());
    ASSERT_EQ("Could not find a facet field named `org_name` in the schema.", res_op.error());

    auto results = coll1->search("Amazon", {"org_name"}, "", {"org_year"}, sort_fields, {0}, 10, 1, FREQUENCY, {false}).get();
    ASSERT_EQ(1, results["hits"].size());

    res_op = coll1->search("fizzbuzz", {"rand_str"}, "", {"rand_str"}, sort_fields, {0}, 10, 1, FREQUENCY, {false});
    ASSERT_EQ("Could not find a facet field named `rand_str` in the schema.", res_op.error());

    results = coll1->search("fizzbuzz", {"rand_str"}, "", {"org_year"}, sort_fields, {0}, 10, 1, FREQUENCY, {false}).get();
    ASSERT_EQ(1, results["hits"].size());

    collectionManager.drop_collection("coll1");
}

TEST_F(CollectionAllFieldsTest, WildcardFieldAndDictionaryField) {
    Collection *coll1;

    std::vector<field> fields = {field(".*", field_types::AUTO, false, true)};

    coll1 = collectionManager.get_collection("coll1").get();
    if (coll1 == nullptr) {
        auto op = collectionManager.create_collection("coll1", 1, fields, "", 0, field_types::AUTO, {}, {}, true);
        ASSERT_TRUE(op.ok());
        coll1 = op.get();
    }

    nlohmann::json doc;
    doc["year"]  = 2000;
    doc["kinds"]  = nlohmann::json::object();
    doc["kinds"]["CGXX"]  = 13;
    doc["kinds"]["ZBXX"]  = 24;

    auto add_op = coll1->add(doc.dump(), CREATE);
    ASSERT_TRUE(add_op.ok());

    auto results = coll1->search("*", {}, "year: 2000", {}, sort_fields, {0}, 10, 1, FREQUENCY, {false}).get();
    ASSERT_EQ(1, results["hits"].size());

    auto schema = coll1->get_fields();
    ASSERT_EQ(5, schema.size());
    ASSERT_EQ(".*", schema[0].name);
    ASSERT_EQ("kinds", schema[1].name);
    ASSERT_EQ("year", schema[2].name);
    ASSERT_EQ("kinds.ZBXX", schema[3].name);
    ASSERT_EQ("kinds.CGXX", schema[4].name);

    // filter on object key
    results = coll1->search("*", {}, "kinds.CGXX: 13", {}, sort_fields, {0}, 10, 1, FREQUENCY, {false}).get();
    ASSERT_EQ(1, results["hits"].size());

    collectionManager.drop_collection("coll1");
}

TEST_F(CollectionAllFieldsTest, DynamicFieldAndDictionaryField) {
    Collection *coll1;

    std::vector<field> fields = {field("k.*", field_types::STRING, false, true),
                                 field(".*", field_types::AUTO, false, true)};

    coll1 = collectionManager.get_collection("coll1").get();
    if (coll1 == nullptr) {
        auto op = collectionManager.create_collection("coll1", 1, fields, "", 0, field_types::AUTO);
        ASSERT_TRUE(op.ok());
        coll1 = op.get();
    }

    nlohmann::json doc;
    doc["kinds"]  = nlohmann::json::object();
    doc["kinds"]["CGXX"]  = 13;
    doc["kinds"]["ZBXX"]  = 24;

    auto add_op = coll1->add(doc.dump(), CREATE);
    ASSERT_FALSE(add_op.ok());
    ASSERT_EQ("Field `kinds` must be a string.", add_op.error());

    collectionManager.drop_collection("coll1");
}

TEST_F(CollectionAllFieldsTest, RegexpIntFieldWithFallbackStringType) {
    Collection *coll1;

    std::vector<field> fields = {field("title", field_types::STRING, true),
                                 field("n.*", field_types::INT32, false, true),
                                 field("s.*", "string*", false, true),
                                 field(".*", field_types::STRING, false, true)};

    coll1 = collectionManager.get_collection("coll1").get();
    if (coll1 == nullptr) {
        auto op = collectionManager.create_collection("coll1", 1, fields, "", 0, field_types::STRING);
        ASSERT_TRUE(op.ok());
        coll1 = op.get();
    }

    nlohmann::json doc;
    doc["title"]  = "Amazon Inc.";
    doc["n_age"]  = 32;
    doc["s_tags"]  = {"shopping"};
    doc["rand_str"]  = "fizzbuzz";

    auto add_op = coll1->add(doc.dump(), CREATE);
    ASSERT_TRUE(add_op.ok());

    // n_age should be of type int32
    auto schema = coll1->get_fields();

    ASSERT_EQ("n_age", schema[4].name);
    ASSERT_EQ(field_types::INT32, schema[4].type);

    ASSERT_EQ("rand_str", schema[5].name);
    ASSERT_EQ(field_types::STRING, schema[5].type);

    ASSERT_EQ("s_tags", schema[6].name);
    ASSERT_EQ(field_types::STRING_ARRAY, schema[6].type);

    collectionManager.drop_collection("coll1");
}

TEST_F(CollectionAllFieldsTest, ContainingWildcardOnlyField) {
    Collection *coll1;

    std::vector<field> fields = {field("company_name", field_types::STRING, false),
                                 field("num_employees", field_types::INT32, false),
                                 field(".*", field_types::BOOL, true, true)};

    coll1 = collectionManager.get_collection("coll1").get();
    if (coll1 == nullptr) {
        auto op = collectionManager.create_collection("coll1", 1, fields, "", 0, field_types::BOOL);
        ASSERT_TRUE(op.ok());
        coll1 = op.get();
    }

    nlohmann::json doc;
    doc["company_name"]  = "Amazon Inc.";
    doc["num_employees"]  = 2000;
    doc["country"]  = "USA";

    auto add_op = coll1->add(doc.dump(), CREATE);
    ASSERT_FALSE(add_op.ok());
    ASSERT_EQ("Field `country` must be a bool.", add_op.error());

    collectionManager.drop_collection("coll1");
}

TEST_F(CollectionAllFieldsTest, DoNotIndexFieldMarkedAsNonIndex) {
    Collection *coll1;

    std::vector<field> fields = {field("company_name", field_types::STRING, false),
                                 field("num_employees", field_types::INT32, false),
                                 field("post", field_types::STRING, false, true, false),
                                 field(".*_txt", field_types::STRING, false, true, false),
                                 field(".*", field_types::AUTO, false, true)};

    coll1 = collectionManager.get_collection("coll1").get();
    if (coll1 == nullptr) {
        auto op = collectionManager.create_collection("coll1", 1, fields, "", 0, field_types::AUTO);
        ASSERT_TRUE(op.ok());
        coll1 = op.get();
    }

    nlohmann::json doc;
    doc["company_name"]  = "Amazon Inc.";
    doc["num_employees"]  = 2000;
    doc["post"]  = "Some post.";
    doc["description_txt"]  = "Rome was not built in a day.";

    auto add_op = coll1->add(doc.dump(), CREATE);
    ASSERT_TRUE(add_op.ok());

    ASSERT_EQ(0, coll1->_get_index()->_get_search_index().count("post"));

    auto res_op = coll1->search("Amazon", {"description_txt"}, "", {}, sort_fields, {0}, 10, 1, FREQUENCY, {false});
    ASSERT_FALSE(res_op.ok());
    ASSERT_EQ("Could not find a field named `description_txt` in the schema.", res_op.error());

    res_op = coll1->search("Amazon", {"post"}, "", {}, sort_fields, {0}, 10, 1, FREQUENCY, {false});
    ASSERT_FALSE(res_op.ok());
    ASSERT_EQ("Field `post` is marked as a non-indexed field in the schema.", res_op.error());

    // wildcard pattern should exclude non-indexed field while searching,
    res_op = coll1->search("Amazon", {"*"}, "", {}, sort_fields, {0}, 10, 1, FREQUENCY, {false});
    ASSERT_TRUE(res_op.ok());
    ASSERT_EQ(1, res_op.get()["hits"].size());

    // try updating a document with non-indexable field
    doc["post"] = "Some post updated.";
    auto update_op = coll1->add(doc.dump(), UPDATE, "0");
    ASSERT_TRUE(add_op.ok());

    ASSERT_EQ(0, coll1->_get_index()->_get_search_index().count("post"));

    auto res = coll1->search("Amazon", {"company_name"}, "", {}, sort_fields, {0}, 10, 1, FREQUENCY, {false}).get();
    ASSERT_EQ("Some post updated.", res["hits"][0]["document"]["post"].get<std::string>());

    // try to delete doc with non-indexable field
    auto del_op = coll1->remove("0");
    ASSERT_TRUE(del_op.ok());

    // facet search should also be disabled
    auto fs_op = coll1->search("Amazon", {"company_name"}, "", {"description_txt"}, sort_fields, {0}, 10, 1, FREQUENCY, {false});
    ASSERT_FALSE(fs_op.ok());
    ASSERT_EQ("Could not find a facet field named `description_txt` in the schema.", fs_op.error());

    fields = {field("company_name", field_types::STRING, false),
              field("num_employees", field_types::INT32, false),
              field("post", field_types::STRING, false, false, false),
              field(".*_txt", field_types::STRING, true, true, false),
              field(".*", field_types::AUTO, false, true)};

    auto op = collectionManager.create_collection("coll2", 1, fields, "", 0, field_types::AUTO);
    ASSERT_FALSE(op.ok());
    ASSERT_EQ("Field `.*_txt` cannot be a facet since it's marked as non-indexable.", op.error());

    fields = {field("company_name", field_types::STRING, false),
              field("num_employees", field_types::INT32, false),
              field("post", field_types::STRING, false, true, false),
              field(".*_txt", field_types::STRING, true, false, false),
              field(".*", field_types::AUTO, false, true)};

    op = collectionManager.create_collection("coll2", 1, fields, "", 0, field_types::AUTO);
    ASSERT_FALSE(op.ok());
    ASSERT_EQ("Field `.*_txt` must be an optional field.", op.error());

    // don't allow catch all field to be non-indexable

    fields = {field("company_name", field_types::STRING, false),
              field("num_employees", field_types::INT32, false),
              field(".*_txt", field_types::STRING, false, true, false),
              field(".*", field_types::AUTO, false, true, false)};

    op = collectionManager.create_collection("coll2", 1, fields, "", 0, field_types::AUTO);
    ASSERT_FALSE(op.ok());
    ASSERT_EQ("Field `.*` cannot be marked as non-indexable.", op.error());

    // allow auto field to be non-indexable

    fields = {field("company_name", field_types::STRING, false),
              field("num_employees", field_types::INT32, false),
              field("noidx_.*", field_types::AUTO, false, true, false)};

    op = collectionManager.create_collection("coll3", 1, fields, "", 0, field_types::AUTO);
    ASSERT_TRUE(op.ok());

    // don't allow facet to be true when index is false
    fields = {field("company_name", field_types::STRING, false),
              field("num_employees", field_types::INT32, false),
              field("facet_noindex", field_types::STRING, true, true, false)};

    op = collectionManager.create_collection("coll4", 1, fields, "", 0, field_types::AUTO);
    ASSERT_FALSE(op.ok());
    ASSERT_EQ("Field `facet_noindex` cannot be a facet since it's marked as non-indexable.", op.error());

    collectionManager.drop_collection("coll1");
    collectionManager.drop_collection("coll2");
    collectionManager.drop_collection("coll3");
    collectionManager.drop_collection("coll4");
}

TEST_F(CollectionAllFieldsTest, NullValueUpdate) {
    Collection *coll1;

    std::vector<field> fields = {field("title", field_types::STRING, false, true),
                                 field(".*_name", field_types::STRING, true, true),
                                 field("unindexed", field_types::STRING, false, true, false),
                                 field(".*", field_types::STRING, false, true)};

    coll1 = collectionManager.get_collection("coll1").get();
    if (coll1 == nullptr) {
        auto op = collectionManager.create_collection("coll1", 1, fields, "", 0, field_types::STRING);
        ASSERT_TRUE(op.ok());
        coll1 = op.get();
    }

    nlohmann::json doc;
    doc["id"]  = "0";
    doc["title"]  = "Running Shoes";
    doc["company_name"]  = "Nike";
    doc["country"]  = "USA";
    doc["unindexed"]  = "Hello";

    auto add_op = coll1->add(doc.dump(), CREATE);
    ASSERT_TRUE(add_op.ok());

    doc["title"] = nullptr;
    doc["company_name"]  = nullptr;
    doc["country"]  = nullptr;

    add_op = coll1->add(doc.dump(), UPDATE);
    ASSERT_TRUE(add_op.ok());

    // try updating the doc with null value again
    add_op = coll1->add(doc.dump(), UPDATE);
    ASSERT_TRUE(add_op.ok());

    // ensure that the fields are removed from the document
    auto results = coll1->search("*", {}, "", {}, {}, {0}, 10, 1, FREQUENCY, {false}).get();

    ASSERT_EQ(1, results["hits"].size());
    ASSERT_EQ(2, results["hits"][0]["document"].size());
    ASSERT_EQ("Hello", results["hits"][0]["document"]["unindexed"].get<std::string>());
    ASSERT_EQ("0", results["hits"][0]["document"]["id"].get<std::string>());

    collectionManager.drop_collection("coll1");
}

TEST_F(CollectionAllFieldsTest, NullValueArrayUpdate) {
    Collection *coll1;

    std::vector<field> fields = {field("titles", field_types::STRING_ARRAY, false, true),
                                 field(".*_names", field_types::STRING_ARRAY, true, true),
                                 field("unindexed", field_types::STRING, false, true, false),
                                 field(".*", field_types::STRING_ARRAY, false, true)};

    coll1 = collectionManager.get_collection("coll1").get();
    if (coll1 == nullptr) {
        auto op = collectionManager.create_collection("coll1", 1, fields, "", 0, field_types::STRING_ARRAY);
        ASSERT_TRUE(op.ok());
        coll1 = op.get();
    }

    nlohmann::json doc;
    doc["id"]  = "0";
    doc["titles"]  = {"Running Shoes"};
    doc["company_names"]  = {"Nike"};
    doc["countries"]  = {"USA", nullptr};
    doc["unindexed"]  = "Hello";

    auto add_op = coll1->add(doc.dump(), CREATE);
    ASSERT_FALSE(add_op.ok());
    ASSERT_EQ("Field `countries` must be an array of string.", add_op.error());

    doc["countries"]  = {nullptr};
    add_op = coll1->add(doc.dump(), CREATE);
    ASSERT_FALSE(add_op.ok());
    ASSERT_EQ("Field `countries` must be an array of string.", add_op.error());

    doc["countries"]  = {"USA"};
    add_op = coll1->add(doc.dump(), CREATE);
    ASSERT_TRUE(add_op.ok());

    ASSERT_EQ(1, coll1->get_num_documents());
    ASSERT_EQ(1, coll1->_get_index()->num_seq_ids());

    doc["titles"] = nullptr;
    doc["company_names"]  = nullptr;
    doc["countries"]  = nullptr;

    add_op = coll1->add(doc.dump(), UPDATE);
    ASSERT_TRUE(add_op.ok());

    // try updating the doc with null value again
    add_op = coll1->add(doc.dump(), UPDATE);
    ASSERT_TRUE(add_op.ok());

    ASSERT_EQ(1, coll1->get_num_documents());

    // ensure that the fields are removed from the document
    auto results = coll1->search("*", {}, "", {}, {}, {0}, 10, 1, FREQUENCY, {false}).get();

    ASSERT_EQ(1, results["hits"].size());
    ASSERT_EQ(2, results["hits"][0]["document"].size());
    ASSERT_EQ("Hello", results["hits"][0]["document"]["unindexed"].get<std::string>());
    ASSERT_EQ("0", results["hits"][0]["document"]["id"].get<std::string>());

    // update with null values inside array
    doc["countries"]  = {nullptr};
    add_op = coll1->add(doc.dump(), UPDATE);
    ASSERT_FALSE(add_op.ok());
    ASSERT_EQ("Field `countries` must be an array of string.", add_op.error());

    doc["countries"]  = {"USA", nullptr};
    add_op = coll1->add(doc.dump(), UPDATE);
    ASSERT_FALSE(add_op.ok());
    ASSERT_EQ("Field `countries` must be an array of string.", add_op.error());

    ASSERT_EQ(1, coll1->get_num_documents());

    collectionManager.drop_collection("coll1");
}

TEST_F(CollectionAllFieldsTest, EmptyArrayShouldBeAcceptedAsFirstValueOfAutoField) {
    Collection *coll1;

    std::vector<field> fields = {field(".*", field_types::AUTO, false, true)};

    coll1 = collectionManager.get_collection("coll1").get();
    if (coll1 == nullptr) {
        auto op = collectionManager.create_collection("coll1", 1, fields, "",
                                                      0, field_types::AUTO);
        ASSERT_TRUE(op.ok());
        coll1 = op.get();
    }

    nlohmann::json doc;
    doc["company_name"]  = "Amazon Inc.";
    doc["tags"]  = nlohmann::json::array();
    doc["country"]  = "USA";

    auto add_op = coll1->add(doc.dump(), CREATE);
    ASSERT_TRUE(add_op.ok());

    collectionManager.drop_collection("coll1");
}

TEST_F(CollectionAllFieldsTest, DISABLED_SchemaUpdateShouldBeAtomicForAllFields) {
    // when a given field in a document is "bad", other fields should not be partially added to schema
    Collection *coll1;

    std::vector<field> fields = {field(".*", field_types::AUTO, false, true),};

    coll1 = collectionManager.get_collection("coll1").get();
    if (coll1 == nullptr) {
        auto op = collectionManager.create_collection("coll1", 1, fields, "",
                                                      0, field_types::AUTO);
        ASSERT_TRUE(op.ok());
        coll1 = op.get();
    }

    // insert a document with bad data for that key, but surrounded by "good" keys
    // this should NOT end up creating schema changes
    nlohmann::json doc;
    doc["int_2"]  = 200;

    auto add_op = coll1->add(doc.dump(), CREATE);
    ASSERT_TRUE(add_op.ok());

    doc["int_1"]  = 100;
    doc["int_2"]  = nlohmann::json::array();
    doc["int_2"].push_back(nlohmann::json::object());
    doc["int_3"]  = 300;

    add_op = coll1->add(doc.dump(), CREATE);
    ASSERT_FALSE(add_op.ok());

    auto f = coll1->get_fields();

    ASSERT_EQ(1, coll1->get_fields().size());
    ASSERT_EQ(0, coll1->get_sort_fields().size());
    ASSERT_EQ(0, coll1->_get_index()->_get_search_index().size());
    ASSERT_EQ(0, coll1->_get_index()->_get_numerical_index().size());

    // now insert document with just "int_1" key
    nlohmann::json doc2;
    doc2["int_1"]  = 200;
    add_op = coll1->add(doc2.dump(), CREATE);
    ASSERT_TRUE(add_op.ok());

    ASSERT_EQ(2, coll1->get_fields().size());
    ASSERT_EQ(1, coll1->get_sort_fields().size());
    ASSERT_EQ(0, coll1->_get_index()->_get_search_index().size());
    ASSERT_EQ(1, coll1->_get_index()->_get_numerical_index().size());

    collectionManager.drop_collection("coll1");
}

TEST_F(CollectionAllFieldsTest, FieldNameMatchingRegexpShouldNotBeIndexed) {
    std::vector<field> fields = {field(".*", field_types::AUTO, false, true),
                                 field("title", field_types::STRING, false),
                                 field("name.*", field_types::STRING, true, true)};

    Collection* coll1 = collectionManager.create_collection("coll1", 1, fields, "", 0, field_types::AUTO).get();

    nlohmann::json doc1;
    doc1["id"] = "0";
    doc1["title"] = "One Two Three";
    doc1["name.*"] = "Rowling";
    doc1["name.*barbaz"] = "JK";
    doc1[".*"] = "foo";

    std::vector<std::string> json_lines;
    json_lines.push_back(doc1.dump());

    coll1->add_many(json_lines, doc1, UPSERT);
    json_lines[0] = doc1.dump();
    coll1->add_many(json_lines, doc1, UPSERT);

    ASSERT_EQ(1, coll1->_get_index()->_get_search_index().size());
    ASSERT_EQ(3, coll1->get_fields().size());

    auto results = coll1->search("one", {"title"},
                                 "", {}, {}, {2}, 10,
                                 1, FREQUENCY, {true},
                                 1, spp::sparse_hash_set<std::string>(),
                                 spp::sparse_hash_set<std::string>(), 10, "", 30, 4, "title", 5, {}, {}, {}, 0,
                                 "<mark>", "</mark>", {}, 1000, true).get();

    ASSERT_EQ(1, results["hits"].size());
}

TEST_F(CollectionAllFieldsTest, AutoFieldValueCoercionRemoval) {
    nlohmann::json schema = R"({
        "name": "coll1",
        "enable_nested_fields": true,
        "fields": [
            {"name": "store", "type": "auto", "optional": true}
        ]
    })"_json;


    auto coll1 = collectionManager.create_collection(schema).get();

    nlohmann::json doc1;
    doc1["id"] = "0";
    doc1["store"]["id"] = 123;

    coll1->add(doc1.dump(), CREATE);

    // string value will be coerced to integer
    doc1["id"] = "1";
    doc1["store"]["id"] = "124";
    coll1->add(doc1.dump(), CREATE);

    // removal should work correctly
    coll1->remove("1");

    auto results = coll1->search("*", {},
                                 "store.id: 124", {}, {}, {2}, 10,
                                 1, FREQUENCY, {true},
                                 1, spp::sparse_hash_set<std::string>(),
                                 spp::sparse_hash_set<std::string>(), 10, "", 30, 4, "title", 5, {}, {}, {}, 0,
                                 "<mark>", "</mark>", {}, 1000, true).get();

    ASSERT_EQ(0, results["found"].get<size_t>());
}

TEST_F(CollectionAllFieldsTest, FieldNameMatchingRegexpShouldNotBeIndexedInNonAutoSchema) {
    std::vector<field> fields = {field("title", field_types::STRING, false),
                                 field("name.*", field_types::STRING, true, true)};

    Collection* coll1 = collectionManager.create_collection("coll1", 1, fields, "", 0, field_types::AUTO).get();

    nlohmann::json doc1;
    doc1["id"] = "0";
    doc1["title"] = "One Two Three";
    doc1["name.*"] = "Rowling";
    doc1["name.*barbaz"] = "JK";
    doc1[".*"] = "foo";

    std::vector<std::string> json_lines;
    json_lines.push_back(doc1.dump());

    coll1->add_many(json_lines, doc1, UPSERT);
    json_lines[0] = doc1.dump();
    coll1->add_many(json_lines, doc1, UPSERT);

    ASSERT_EQ(1, coll1->_get_index()->_get_search_index().size());
    ASSERT_EQ(2, coll1->get_fields().size());

    auto results = coll1->search("one", {"title"},
                                 "", {}, {}, {2}, 10,
                                 1, FREQUENCY, {true},
                                 1, spp::sparse_hash_set<std::string>(),
                                 spp::sparse_hash_set<std::string>(), 10, "", 30, 4, "title", 5, {}, {}, {}, 0,
                                 "<mark>", "</mark>", {}, 1000, true).get();

    ASSERT_EQ(1, results["hits"].size());
}

TEST_F(CollectionAllFieldsTest, EmbedFromFieldJSONInvalidField) {
    EmbedderManager::set_model_dir(test_models_dir());
    nlohmann::json field_json;
    field_json["name"] = "embedding";
    field_json["type"] = "float[]";
    field_json["embed"] = nlohmann::json::object();
    field_json["embed"]["from"] = {"name"};
    field_json["embed"]["model_config"] = nlohmann::json::object();
    field_json["embed"]["model_config"]["model_name"] = "ts/e5-small";

    std::vector<field> fields;
    std::string fallback_field_type;
    auto arr = nlohmann::json::array();
    arr.push_back(field_json);

    auto field_op = field::json_fields_to_fields(false, arr, fallback_field_type, fields);

    ASSERT_FALSE(field_op.ok());
    ASSERT_EQ("Property `embed.from` can only refer to string, string array or image (for supported models) fields.", field_op.error());
}

TEST_F(CollectionAllFieldsTest, EmbedFromNotArray) {
    EmbedderManager::set_model_dir(test_models_dir());
    nlohmann::json field_json;
    field_json["name"] = "embedding";
    field_json["type"] = "float[]";
    field_json["embed"] = nlohmann::json::object();
    field_json["embed"]["from"] = "name";
    field_json["embed"]["model_config"] = nlohmann::json::object();
    field_json["embed"]["model_config"]["model_name"] = "ts/e5-small";

    std::vector<field> fields;
    std::string fallback_field_type;
    auto arr = nlohmann::json::array();
    arr.push_back(field_json);

    auto field_op = field::json_fields_to_fields(false, arr, fallback_field_type, fields);

    ASSERT_FALSE(field_op.ok());
    ASSERT_EQ("Property `embed.from` must be an array.", field_op.error());
}

TEST_F(CollectionAllFieldsTest, ModelParametersWithoutEmbedFrom) {
    EmbedderManager::set_model_dir(test_models_dir());
    nlohmann::json field_json;
    field_json["name"] = "embedding";
    field_json["type"] = "float[]";
    field_json["embed"]["model_config"] = nlohmann::json::object();
    field_json["embed"]["model_config"]["model_name"] = "ts/e5-small";

    std::vector<field> fields;
    std::string fallback_field_type;
    auto arr = nlohmann::json::array();
    arr.push_back(field_json);

    auto field_op = field::json_fields_to_fields(false, arr, fallback_field_type, fields);
    ASSERT_FALSE(field_op.ok());
    ASSERT_EQ("Property `embed` must contain a `from` property.", field_op.error());
}

TEST_F(CollectionAllFieldsTest, EmbedFromBasicValid) {
    EmbedderManager::set_model_dir(test_models_dir());
    nlohmann::json schema = R"({
        "name": "obj_coll",
        "fields": [
            {"name": "name", "type": "string"},
            {"name": "embedding", "type":"float[]", "embed":{"from": ["name"],
                "model_config": {"model_name": "ts/e5-small"}}}
        ]
    })"_json;

    auto obj_coll_op = collectionManager.create_collection(schema);

    ASSERT_TRUE(obj_coll_op.ok());
    Collection* obj_coll = obj_coll_op.get();

    nlohmann::json doc1;
    doc1["name"] = "One Two Three";

    auto add_res = obj_coll->add(doc1.dump());

    ASSERT_TRUE(add_res.ok());
    ASSERT_TRUE(add_res.get()["name"].is_string());
    ASSERT_TRUE(add_res.get()["embedding"].is_array());
    ASSERT_EQ(384, add_res.get()["embedding"].size());

}

TEST_F(CollectionAllFieldsTest, WrongDataTypeForEmbedFrom) {
    nlohmann::json schema = R"({
        "name": "obj_coll",
        "fields": [
            {"name": "age", "type": "int32"},
            {"name": "embedding", "type":"float[]", "embed":{"from": ["age"],
                "model_config": {"model_name": "ts/e5-small"}}}
        ]
    })"_json;

    auto obj_coll_op = collectionManager.create_collection(schema);

    ASSERT_FALSE(obj_coll_op.ok());
    ASSERT_EQ("Property `embed.from` can only refer to string, string array or image (for supported models) fields.", obj_coll_op.error());
}

TEST_F(CollectionAllFieldsTest, StoreInvalidInput) {
        nlohmann::json schema = R"({
        "name": "obj_coll",
        "fields": [
            {"name": "age", "type": "int32", "store": "qwerty"}
        ]
    })"_json;


    auto obj_coll_op = collectionManager.create_collection(schema);

    ASSERT_FALSE(obj_coll_op.ok());
    ASSERT_EQ("The `store` property of the field `age` should be a boolean.", obj_coll_op.error());
}

TEST_F(CollectionAllFieldsTest, InvalidstemValue) {
    nlohmann::json schema = R"({
        "name": "test",
        "fields": [
            {"name": "name", "type": "string", "stem": "qwerty"}
        ]
    })"_json;
    
    auto obj_coll_op = collectionManager.create_collection(schema);
    ASSERT_FALSE(obj_coll_op.ok());
    ASSERT_EQ("The `stem` property of the field `name` should be a boolean.", obj_coll_op.error());

    schema = R"({
        "name": "test",
        "fields": [
            {"name": "name", "type": "int32", "stem": true}
        ]
    })"_json;

    obj_coll_op = collectionManager.create_collection(schema);
    ASSERT_FALSE(obj_coll_op.ok());
    ASSERT_EQ("The `stem` property is only allowed for string and string[] fields.", obj_coll_op.error());
}

TEST_F(CollectionAllFieldsTest, GeopointSortValue) {
    nlohmann::json schema = R"({
        "name": "test",
        "fields": [
            {"name": "geo", "type": "geopoint", "sort": false}
        ]
    })"_json;

    auto create_op = collectionManager.create_collection(schema);
    ASSERT_FALSE(create_op.ok());
    ASSERT_EQ("The `sort` property of the field `geo` having `geopoint` type cannot be `false`."
               " The sort index is used during GeoSearch.", create_op.error());

    schema = R"({
        "name": "test",
        "fields": [
            {"name": "geo_array", "type": "geopoint[]", "sort": false}
        ]
    })"_json;

    create_op = collectionManager.create_collection(schema);
    ASSERT_FALSE(create_op.ok());
    ASSERT_EQ("The `sort` property of the field `geo_array` having `geopoint[]` type cannot be `false`."
              " The sort index is used during GeoSearch.", create_op.error());

}

TEST_F(CollectionAllFieldsTest, FieldTokenSeparators) {
    nlohmann::json schema = R"({
        "name": "TokenSymbols",
        "fields": [
            {"name": "product", "type": "string", "token_separators":["-"], "symbols_to_index":["_"]}
        ]
    })"_json;

    auto create_op = collectionManager.create_collection(schema);
    ASSERT_TRUE(create_op.ok());

    Collection *coll = create_op.get();
    const auto &fields = coll->get_fields();

    ASSERT_EQ(1, fields.size());
    ASSERT_EQ(1, fields[0].token_separators.size());
    ASSERT_EQ('-', fields[0].token_separators.at(0));
    ASSERT_EQ(1, fields[0].symbols_to_index.size());
    ASSERT_EQ('_', fields[0].symbols_to_index.at(0));

    //create another collection without fieldwise token separators
    nlohmann::json schema2 = R"({
                "name": "TokenSymbols2",
                "fields": [
                    {"name": "product", "type": "string"}
                ]
            })"_json;

    create_op = collectionManager.create_collection(schema2);
    ASSERT_TRUE(create_op.ok());

    Collection *coll2 = create_op.get();

    nlohmann::json doc;

    doc["product"] = "Nike-Running Shoe";
    ASSERT_TRUE(coll->add(doc.dump()).ok());
    ASSERT_TRUE(coll2->add(doc.dump()).ok());

    doc["product"] = "Adidias_Running_Shoe";
    ASSERT_TRUE(coll->add(doc.dump()).ok());
    ASSERT_TRUE(coll2->add(doc.dump()).ok());

    auto res = coll->search("running", {"product"}, "", {}, {}, {2}, 1, 1, FREQUENCY, {true}, 1,
                            spp::sparse_hash_set<std::string>(),
                            spp::sparse_hash_set<std::string>(), 5, "", 30, 4, "", 20, {}, {}, {}, 0, "<mark>", "</mark>",
                            {}, 1000,
                            true, false, true, "", false, 6000 * 1000, 4, 7, fallback, 4, {off}, 3, 3, 2, 2, false, "",
                            true, 0, max_score, 100, 0, 0, 4294967295UL, "").get();

    ASSERT_EQ(1, res["hits"].size());
    ASSERT_EQ("0", res["hits"][0]["document"]["id"]);

    //search in anothe collection without fieldwise token separators
    res = coll2->search("running", {"product"}, "", {}, {}, {2}, 1, 1, FREQUENCY, {true}, 1,
                        spp::sparse_hash_set<std::string>(),
                        spp::sparse_hash_set<std::string>(), 5, "", 30, 4, "", 20, {}, {}, {}, 0, "<mark>", "</mark>", {},
                        1000,
                        true, false, true, "", false, 6000 * 1000, 4, 7, fallback, 4, {off}, 3, 3, 2, 2, false, "", true, 0,
                        max_score, 100, 0, 0, 4294967295UL, "").get();

    ASSERT_EQ(0, res["hits"].size());

    //field level token separators should take presidence over collection level
    nlohmann::json schema3 = R"({
                "name": "TokenSymbols3",
                "fields": [
                    {"name": "product", "type": "string", "token_separators":["-"]}
                ],
                "token_separators":["_"]
            })"_json;

    create_op = collectionManager.create_collection(schema3);
    ASSERT_TRUE(create_op.ok());

    Collection *coll3 = create_op.get();

    doc["product"] = "Nike-Running_Shoe";
    ASSERT_TRUE(coll3->add(doc.dump()).ok());

    doc["product"] = "Nike_Running-Shoe";
    ASSERT_TRUE(coll3->add(doc.dump()).ok());

    res = coll->search("running", {"product"}, "", {}, {}, {2}, 1, 1, FREQUENCY, {true}, 1,
                       spp::sparse_hash_set<std::string>(),
                       spp::sparse_hash_set<std::string>(), 5, "", 30, 4, "", 20, {}, {}, {}, 0, "<mark>", "</mark>", {},
                       1000,
                       true, false, true, "", false, 6000 * 1000, 4, 7, fallback, 4, {off}, 3, 3, 2, 2, false, "", true, 0,
                       max_score, 100, 0, 0, 4294967295UL, "").get();

    ASSERT_EQ(1, res["hits"].size());
    ASSERT_EQ("0", res["hits"][0]["document"]["id"]); //field token separator works over collection level

    //validation

    //multi char string is not permitted
    nlohmann::json invalid_schema = R"({
                "name": "invalid_schema",
                "fields": [
                    {"name": "product", "type": "string", "token_separators":["_+#"], "symbols_to_index":["_"]}
                ]
            })"_json;

    create_op = collectionManager.create_collection(invalid_schema);
    ASSERT_FALSE(create_op.ok());
    ASSERT_EQ("The `token_separators` must be an array of characters.", create_op.error());

    //non string vals not permitted
    invalid_schema = R"({
                    "name": "invalid_schema",
                    "fields": [
                        {"name": "product", "type": "string", "token_separators":["_"], "symbols_to_index":[1]}
                    ]
                })"_json;

    create_op = collectionManager.create_collection(invalid_schema);
    ASSERT_FALSE(create_op.ok());
    ASSERT_EQ("The `symbols_to_index` must be an array of characters.", create_op.error());
}

TEST_F(CollectionAllFieldsTest, FieldTokenSeparatorsOnRestart) {
    nlohmann::json schema = R"({
        "name": "TokenSymbols",
        "fields": [
            {"name": "product", "type": "string", "token_separators":["-"], "symbols_to_index":["_"]},
            {"name": "desc", "type": "string", "token_separators":["&"], "symbols_to_index":["$"]}
        ]
    })"_json;

    auto create_op = collectionManager.create_collection(schema);
    ASSERT_TRUE(create_op.ok());

    Collection* collection = create_op.get();

    auto fields = collection->get_fields();

    ASSERT_EQ(2, fields.size());
    ASSERT_EQ("product", fields[0].name);
    ASSERT_EQ(1, fields[0].token_separators.size());
    ASSERT_EQ('-', fields[0].token_separators[0]);
    ASSERT_EQ(1, fields[0].symbols_to_index.size());
    ASSERT_EQ('_', fields[0].symbols_to_index[0]);

    ASSERT_EQ("desc", fields[1].name);
    ASSERT_EQ(1, fields[1].token_separators.size());
    ASSERT_EQ('&', fields[1].token_separators[0]);
    ASSERT_EQ(1, fields[1].symbols_to_index.size());
    ASSERT_EQ('$', fields[1].symbols_to_index[0]);

    //dispose collection manager and reload
    collectionManager.dispose();
    delete store;
    fields.clear();

    std::string state_dir_path = test_tmp_path("/collection_all_fields");
    store = new Store(state_dir_path);

    collectionManager.init(store, 1.0, "auth_key", quit);
    collectionManager.load(8, 1000);

    collection = collectionManager.get_collection("TokenSymbols").get();

    fields = collection->get_fields();

    ASSERT_EQ(2, fields.size());
    ASSERT_EQ("product", fields[0].name);
    ASSERT_EQ(1, fields[0].token_separators.size());
    ASSERT_EQ('-', fields[0].token_separators[0]);
    ASSERT_EQ(1, fields[0].symbols_to_index.size());
    ASSERT_EQ('_', fields[0].symbols_to_index[0]);

    ASSERT_EQ("desc", fields[1].name);
    ASSERT_EQ(1, fields[1].token_separators.size());
    ASSERT_EQ('&', fields[1].token_separators[0]);
    ASSERT_EQ(1, fields[1].symbols_to_index.size());
    ASSERT_EQ('$', fields[1].symbols_to_index[0]);
}

TEST_F(CollectionAllFieldsTest, FieldNameEmpty) {
    nlohmann::json schema = R"({
        "name": "test",
        "fields": [ {"name": "", "type": "string"} ]
    })"_json;

    auto create_op = collectionManager.create_collection(schema);
    ASSERT_FALSE(create_op.ok());
    ASSERT_EQ("Field name cannot be empty.", create_op.error());
}

// Imports `lines` into two collections created from `schema`: as one batch, and one line per batch.
// A one-line batch reads the collection's fields fresh, so the two must agree on every line result,
// the final schema and every stored document.
static void assert_batch_matches_single_line_imports(CollectionManager& collectionManager, const nlohmann::json& schema,
                                                     const std::vector<std::string>& lines,
                                                     const std::vector<std::string>& ids) {
    // create_collection adds keys to the request, so each collection gets its own copy
    nlohmann::json batched_schema = schema;
    batched_schema["name"] = "batched";
    auto batched_op = collectionManager.create_collection(batched_schema);
    ASSERT_TRUE(batched_op.ok()) << batched_op.error();
    Collection* batched = batched_op.get();

    nlohmann::json single_schema = schema;
    single_schema["name"] = "single";
    auto single_op = collectionManager.create_collection(single_schema);
    ASSERT_TRUE(single_op.ok()) << single_op.error();
    Collection* single = single_op.get();

    std::vector<std::string> batched_results = lines;
    nlohmann::json document;
    batched->add_many(batched_results, document);

    std::vector<std::string> single_results;
    for(const auto& line: lines) {
        std::vector<std::string> one_line = {line};
        single->add_many(one_line, document);
        single_results.push_back(one_line[0]);
    }

    for(size_t i = 0; i < lines.size(); i++) {
        ASSERT_EQ(single_results[i], batched_results[i]) << "line " << i << ": " << lines[i];
    }

    ASSERT_EQ(single->get_summary_json()["fields"], batched->get_summary_json()["fields"]);
    ASSERT_EQ(single->get_num_documents(), batched->get_num_documents());

    for(const auto& id: ids) {
        auto single_doc = single->get(id);
        auto batched_doc = batched->get(id);
        ASSERT_EQ(single_doc.ok(), batched_doc.ok()) << "id " << id;
        if(single_doc.ok()) {
            ASSERT_EQ(single_doc.get(), batched_doc.get()) << "id " << id;
        }
    }

    collectionManager.drop_collection("batched");
    collectionManager.drop_collection("single");
}

TEST_F(CollectionAllFieldsTest, BatchDetectsFieldsAddedByEarlierDocsOfTheSameBatch) {
    // Every document after the first sees fields that earlier documents of the same batch added.
    nlohmann::json schema = R"({
        "enable_nested_fields": true,
        "fields": [{"name": ".*", "type": "auto"}]
    })"_json;

    std::vector<std::string> lines = {
        R"({"id": "0", "title": "first", "count": 1})",
        // `count` exists now, so the string is coerced, and `rating` is a new field
        R"({"id": "1", "title": "second", "count": "2", "rating": 4.5})",
        // `count` cannot be coerced to the type the first document gave it
        R"({"id": "2", "title": "third", "count": "many"})",
        R"({"id": "3", "specs": {"color": "red", "size": 10}})",
        // `specs.size` exists as int64 now
        R"({"id": "4", "specs": {"color": "blue", "size": "large"}})",
        // a new child of an object an earlier document added
        R"({"id": "5", "specs": {"color": "green", "weight": 2.5}, "tags": ["a", "b"]})",
        // a repeated id makes the batch index what it has so far, then continue
        R"({"id": "1", "title": "second again"})",
        R"({"id": "6", "items": [{"sku": "a", "qty": 1}, {"sku": "b", "qty": 2}]})",
        R"({"id": "7", "items": [{"sku": "c", "qty": "3"}], "specs": {"weight": 1}})",
    };

    assert_batch_matches_single_line_imports(collectionManager, schema, lines,
                                             {"0", "1", "2", "3", "4", "5", "6", "7"});

    // the comparison above is only meaningful if the batch added fields part way through
    schema["name"] = "check";
    Collection* coll = collectionManager.create_collection(schema).get();
    nlohmann::json document;
    std::vector<std::string> batch = lines;
    coll->add_many(batch, document);

    std::set<std::string> field_names;
    for(const auto& f: coll->get_fields()) {
        field_names.insert(f.name);
    }
    for(const auto& name: {"count", "rating", "specs.color", "specs.size", "specs.weight", "tags",
                           "items.sku", "items.qty"}) {
        ASSERT_EQ(1, field_names.count(name)) << name;
    }
    ASSERT_EQ(2.5, coll->get("5").get()["specs"]["weight"].get<double>());
    ASSERT_FALSE(coll->get("2").ok());
    collectionManager.drop_collection("check");
}

TEST_F(CollectionAllFieldsTest, BatchDetectsDynamicFieldsAddedByEarlierDocsOfTheSameBatch) {
    nlohmann::json schema = R"({
        "enable_nested_fields": true,
        "fields": [
            {"name": "name", "type": "string"},
            {"name": "price", "type": "object", "optional": true},
            {"name": "price\\..*\\.amount", "type": "int64", "optional": true}
        ]
    })"_json;

    std::vector<std::string> lines = {
        R"({"id": "0", "name": "a", "price": {"USD": {"amount": 100}}})",
        R"({"id": "1", "name": "b", "price": {"USD": {"amount": 200}, "CAD": {"amount": 300}}})",
        // `price.EUR.amount` cannot be an int64
        R"({"id": "2", "name": "c", "price": {"EUR": {"amount": "x"}}})",
        R"({"id": "3", "name": "d", "price": {"EUR": {"amount": 5}}})",
        R"({"id": "4", "name": "e"})",
    };

    assert_batch_matches_single_line_imports(collectionManager, schema, lines, {"0", "1", "2", "3", "4"});
}

TEST_F(CollectionAllFieldsTest, BatchUpdateSeesFieldAddedEarlierInTheSameBatch) {
    // The first update adds `count` to the schema. The last update sets it to null, which removes the value
    // only if that update sees `count` as a schema field.
    nlohmann::json schema = R"({
        "name": "coll1",
        "fields": [{"name": ".*", "type": "auto"}]
    })"_json;

    auto op = collectionManager.create_collection(schema);
    ASSERT_TRUE(op.ok()) << op.error();
    Collection* coll1 = op.get();

    nlohmann::json document;
    std::vector<std::string> json_lines = {
        R"({"id": "0", "title": "first"})",
        R"({"id": "1", "title": "second"})",
    };
    ASSERT_TRUE(coll1->add_many(json_lines, document)["success"].get<bool>());

    json_lines = {
        R"({"id": "0", "count": 5})",
        R"({"id": "1", "count": 7})",
        R"({"id": "0", "count": null})",
    };
    ASSERT_TRUE(coll1->add_many(json_lines, document, UPDATE)["success"].get<bool>());

    auto doc0 = coll1->get("0");
    ASSERT_TRUE(doc0.ok());
    ASSERT_EQ(0, doc0.get().count("count")) << doc0.get().dump();
    ASSERT_EQ("first", doc0.get()["title"].get<std::string>());

    auto doc1 = coll1->get("1");
    ASSERT_TRUE(doc1.ok());
    ASSERT_EQ(7, doc1.get()["count"].get<int64_t>());

    auto results = coll1->search("*", {}, "count:>0", {}, {}, {0}, 10, 1, FREQUENCY, {false}).get();
    ASSERT_EQ(1, results["found"].get<size_t>());
    ASSERT_EQ("1", results["hits"][0]["document"]["id"].get<std::string>());

    collectionManager.drop_collection("coll1");
}
