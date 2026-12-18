#include <gtest/gtest.h>
#include "index.h"
#include <vector>
#include <s2/s2loop.h>

TEST(IndexTest, StringArrayUpdateKeepsUnchangedPostings) {
    tsl::htrie_map<char, field> schema;
    schema.emplace("tags", field("tags", field_types::STRING_ARRAY, true));
    auto check = [&](std::vector<std::string> before, std::vector<std::string> after,
                     const std::set<std::string>& expected) {
        index_record record(0, 1, {{"tags", after}}, UPDATE, DIRTY_VALUES::REJECT);
        record.is_update = true;
        record.del_doc = {{"tags", before}};
        Index::compute_token_offsets_facets(record, schema, {}, {});
        const auto& offsets = record.field_index.at("tags").offsets;
        std::set<std::string> actual;
        for(const auto& entry: offsets) {
            actual.insert(entry.first);
        }
        ASSERT_EQ(expected, actual);
        ASSERT_EQ(after, record.doc.at("tags").get<std::vector<std::string>>());
        ASSERT_EQ(before, record.del_doc.at("tags").get<std::vector<std::string>>());
    };

    check({"red", "blue"}, {"red", "blue", "green"}, {"green"});
    check({"red", "blue"}, {"red"}, {});
    check({"red", "blue"}, {"red", "green"}, {"green"});
    check({"red", "red"}, {"red"}, {"red"});
    check({"red", "blue"}, {"blue", "red"}, {"red", "blue"});
    check({"red car", "red hat"}, {"red car", "blue hat"}, {"red", "blue"});
    check({"red car"}, {"red car park"}, {"car", "park"});
    check({"red"}, {"RED"}, {});
}

/*TEST(IndexTest, PointInPolygon180thMeridian) {
    // somewhere in far eastern russia
    GeoCoord verts[3] = {
        {67.63378886620751, 179.87924212491276},
        {67.6276069384328, -179.8364939577639},
        {67.5749950728145, 179.94421673458666}
    };


    *//*std::vector<S2Point> vertices;
    for(size_t point_index = 0; point_index < 4; point_index++) {
        S2Point vertex = S2LatLng::FromDegrees(verts[point_index].lat, verts[point_index].lon).ToPoint();
        vertices.emplace_back(vertex);
    }

    S2Loop region(vertices);*//*

    Geofence poly1{3, verts};
    double offset = Index::transform_for_180th_meridian(poly1);

    GeoCoord point1 = {67.61896440098865, 179.9998420463554};
    GeoCoord point2 = {67.6332378896519, 179.88828622883355};
    GeoCoord point3 = {67.62717271243574, -179.85954137693625};

    GeoCoord point4 = {67.65842784263879, -179.79268650445243};
    GeoCoord point5 = {67.62016647245217, 179.83764198608083};

    Index::transform_for_180th_meridian(point1, offset);
    Index::transform_for_180th_meridian(point2, offset);
    Index::transform_for_180th_meridian(point3, offset);
    Index::transform_for_180th_meridian(point4, offset);
    Index::transform_for_180th_meridian(point5, offset);

    *//*ASSERT_TRUE(region.Contains(S2LatLng::FromDegrees(point1.lat, point1.lon).ToPoint()));
    ASSERT_TRUE(region.Contains(S2LatLng::FromDegrees(point2.lat, point2.lon).ToPoint()));
    ASSERT_TRUE(region.Contains(S2LatLng::FromDegrees(point3.lat, point3.lon).ToPoint()));
    ASSERT_FALSE(region.Contains(S2LatLng::FromDegrees(point4.lat, point4.lon).ToPoint()));
    ASSERT_FALSE(region.Contains(S2LatLng::FromDegrees(point5.lat, point5.lon).ToPoint()));
*//*
    ASSERT_TRUE(Index::is_point_in_polygon(poly1, point1));
    ASSERT_TRUE(Index::is_point_in_polygon(poly1, point2));
    ASSERT_TRUE(Index::is_point_in_polygon(poly1, point3));

    ASSERT_FALSE(Index::is_point_in_polygon(poly1, point4));
    ASSERT_FALSE(Index::is_point_in_polygon(poly1, point5));
}*/

TEST(IndexTest, GeoPointPackUnpack) {
    std::vector<std::pair<double, double>> latlngs = {
        {43.677223,-79.630556},
        {-0.041935, 65.433296},     // Indian Ocean Equator
        {-66.035056, 173.187202},   // Newzealand
        {-65.015656, -158.336234},  // Southern Ocean
        {84.552144, -159.742483},   // Arctic Ocean
        {84.517046, 171.730040}     // Siberian Sea
    };

    for(auto& latlng: latlngs) {
        int64_t packed_latlng = GeoPoint::pack_lat_lng(latlng.first, latlng.second);
        S2LatLng s2LatLng;
        GeoPoint::unpack_lat_lng(packed_latlng, s2LatLng);
        ASSERT_FLOAT_EQ(latlng.first, s2LatLng.lat().degrees());
        ASSERT_FLOAT_EQ(latlng.second, s2LatLng.lng().degrees());
    }
}
