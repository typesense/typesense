#include <gtest/gtest.h>
#include <random>
#include <set>
#include "trigram_index.h"

namespace {
    std::vector<std::string> search(const trigram_index_t& index, const std::string& query,
                                    size_t max_extra_prefix = INT16_MAX, size_t max_extra_suffix = INT16_MAX) {
        std::vector<std::string> matches;
        bool served = index.search(query, max_extra_prefix, max_extra_suffix,
                                   [&](std::string_view token) { matches.emplace_back(token); });
        EXPECT_TRUE(served);
        std::sort(matches.begin(), matches.end());
        return matches;
    }
}

TEST(TrigramIndexTest, ExtractTrigrams) {
    std::vector<uint32_t> trigrams;
    trigram_index_t::extract_trigrams("ab", trigrams);
    ASSERT_TRUE(trigrams.empty());

    trigram_index_t::extract_trigrams("abc", trigrams);
    ASSERT_EQ(1, trigrams.size());
    ASSERT_EQ((uint32_t('a') << 16) | (uint32_t('b') << 8) | uint32_t('c'), trigrams[0]);

    // duplicates are removed: "aaaa" => {"aaa"}, "abab" => {"aba", "bab"}
    trigrams.clear();
    trigram_index_t::extract_trigrams("aaaa", trigrams);
    ASSERT_EQ(1, trigrams.size());

    trigrams.clear();
    trigram_index_t::extract_trigrams("abab", trigrams);
    ASSERT_EQ(2, trigrams.size());
    ASSERT_TRUE(std::is_sorted(trigrams.begin(), trigrams.end()));

    // high bytes (UTF-8) must not sign-extend into neighbouring positions
    trigrams.clear();
    trigram_index_t::extract_trigrams("\xff\xfe\xfd", trigrams);
    ASSERT_EQ(1, trigrams.size());
    ASSERT_EQ(0xfffefdu, trigrams[0]);
}

TEST(TrigramIndexTest, BasicSearch) {
    trigram_index_t index;
    index.insert("gh100037in8900x");
    index.insert("x100037sg89007120x");
    index.insert("hydghsgah");
    index.insert("running");

    ASSERT_EQ(4, index.num_tokens());

    ASSERT_EQ((std::vector<std::string>{"gh100037in8900x", "x100037sg89007120x"}), search(index, "100037"));
    ASSERT_EQ((std::vector<std::string>{"running"}), search(index, "nni"));
    ASSERT_EQ((std::vector<std::string>{"hydghsgah"}), search(index, "hydghsgah"));
    ASSERT_TRUE(search(index, "zzz").empty());
    ASSERT_TRUE(search(index, "100037x").empty());
}

TEST(TrigramIndexTest, ShortQueriesAreNotServed) {
    trigram_index_t index;
    index.insert("running");

    bool called = false;
    ASSERT_FALSE(index.search("nn", INT16_MAX, INT16_MAX, [&](std::string_view) { called = true; }));
    ASSERT_FALSE(index.search("", INT16_MAX, INT16_MAX, [&](std::string_view) { called = true; }));
    ASSERT_FALSE(called);
}

TEST(TrigramIndexTest, CandidatesAreVerified) {
    // "abcxbcd" contains both trigrams of "abcd" but not "abcd" itself
    trigram_index_t index;
    index.insert("abcxbcd");
    index.insert("zabcdz");

    ASSERT_EQ((std::vector<std::string>{"zabcdz"}), search(index, "abcd"));
}

TEST(TrigramIndexTest, PrefixAndSuffixLimits) {
    trigram_index_t index;
    index.insert("gh100037in8900x");      // 2 extra prefix bytes, 7 extra suffix bytes for "100037"
    index.insert("x100037sg89007120x");   // 1 extra prefix byte, 11 extra suffix bytes

    ASSERT_EQ((std::vector<std::string>{"x100037sg89007120x"}), search(index, "100037", 1));
    ASSERT_EQ(2, search(index, "100037", 2).size());
    ASSERT_EQ((std::vector<std::string>{"gh100037in8900x"}), search(index, "100037", INT16_MAX, 7));
    ASSERT_TRUE(search(index, "100037", 0, INT16_MAX).empty());
}

TEST(TrigramIndexTest, InsertIsIdempotentAndEraseWorks) {
    trigram_index_t index;
    index.insert("running");
    index.insert("running");
    index.insert("cunning");
    ASSERT_EQ(2, index.num_tokens());

    ASSERT_EQ((std::vector<std::string>{"cunning", "running"}), search(index, "unni"));

    index.erase("running");
    ASSERT_FALSE(index.contains("running"));
    ASSERT_EQ((std::vector<std::string>{"cunning"}), search(index, "unni"));

    // erasing an absent token is a no-op
    index.erase("running");
    index.erase("nope");
    ASSERT_EQ(1, index.num_tokens());

    index.erase("cunning");
    ASSERT_EQ(0, index.num_tokens());
    ASSERT_EQ(0, index.num_trigrams());
    ASSERT_TRUE(search(index, "unni").empty());

    // re-insert after erase
    index.insert("running");
    ASSERT_EQ((std::vector<std::string>{"running"}), search(index, "unni"));
}

TEST(TrigramIndexTest, ShortTokensAreNotIndexed) {
    trigram_index_t index;
    index.insert("ab");
    ASSERT_EQ(0, index.num_tokens());
    ASSERT_FALSE(index.contains("ab"));
}

TEST(TrigramIndexTest, Utf8) {
    trigram_index_t index;
    index.insert("پودرخمیرپیراشکی");
    index.insert("пирожок");

    ASSERT_EQ((std::vector<std::string>{"پودرخمیرپیراشکی"}), search(index, "پیراشکی"));
    ASSERT_EQ((std::vector<std::string>{"пирожок"}), search(index, "рож"));
}

TEST(TrigramIndexTest, MatchesBruteForceOnRandomData) {
    // property test: trigram search must return exactly what a brute-force scan returns
    std::mt19937 rng(42);
    std::uniform_int_distribution<int> len_dist(1, 12);
    std::uniform_int_distribution<int> char_dist(0, 3);  // tiny alphabet => lots of shared trigrams

    auto random_str = [&](size_t len) {
        std::string s;
        for(size_t i = 0; i < len; i++) {
            s += char('a' + char_dist(rng));
        }
        return s;
    };

    trigram_index_t index;
    std::set<std::string> tokens;

    // the index keeps views of the inserted bytes, so tokens live in the (node based) set while indexed
    for(size_t i = 0; i < 2000; i++) {
        const std::string& token = *tokens.insert(random_str(len_dist(rng))).first;
        index.insert(token);
    }

    // erase a random subset
    std::vector<std::string> to_erase;
    for(const auto& token: tokens) {
        if(rng() % 3 == 0) {
            to_erase.push_back(token);
        }
    }
    for(const auto& token: to_erase) {
        index.erase(token);
        tokens.erase(token);
    }

    // with a 4 letter alphabet the (at most 64) trigrams are shared by far more than COMPACT_POSTINGS_MAX tokens,
    // so this exercises the compressed lists
    ASSERT_GT(index.num_compressed_trigrams(), 0u);

    for(size_t i = 0; i < 300; i++) {
        auto query = random_str(3 + (rng() % 4));
        size_t max_extra_prefix = (rng() % 2) ? INT16_MAX : (rng() % 4);
        size_t max_extra_suffix = (rng() % 2) ? INT16_MAX : (rng() % 4);

        std::vector<std::string> expected;
        for(const auto& token: tokens) {
            if(token.size() >= trigram_index_t::TRIGRAM_LEN &&
               trigram_index_t::infix_match(token, query, max_extra_prefix, max_extra_suffix)) {
                expected.push_back(token);
            }
        }

        ASSERT_EQ(expected, search(index, query, max_extra_prefix, max_extra_suffix)) << "query: " << query;
    }
}

TEST(TrigramIndexTest, KeepsViewsOfCallerBytes) {
    // the index must not copy tokens: matches point into the caller's buffers
    const std::string running = "running";
    const std::string cunning = "cunning";

    trigram_index_t index;
    index.insert(running);
    index.insert(cunning);

    std::vector<const char*> match_ptrs;
    ASSERT_TRUE(index.search("unni", INT16_MAX, INT16_MAX,
                             [&](std::string_view token) { match_ptrs.push_back(token.data()); }));
    std::sort(match_ptrs.begin(), match_ptrs.end());
    std::vector<const char*> expected = {running.data(), cunning.data()};
    std::sort(expected.begin(), expected.end());
    ASSERT_EQ(expected, match_ptrs);

    // a different buffer holding the same bytes finds and erases the token
    const std::string other_buffer = std::string("runn") + "ing";
    ASSERT_TRUE(index.contains(other_buffer));
    index.erase(other_buffer);
    ASSERT_FALSE(index.contains(running));
    ASSERT_EQ((std::vector<std::string>{"cunning"}), search(index, "unni"));
}

TEST(TrigramIndexTest, RecycledIdsKeepListsSorted) {
    // erase + insert reuses token ids, which must be inserted in order into existing posting lists
    std::vector<std::string> tokens;
    for(int i = 0; i < 300; i++) {
        tokens.push_back("tok" + std::to_string(1000 + i) + "abc");
    }

    trigram_index_t index;
    for(const auto& t: tokens) {
        index.insert(t);
    }

    for(int i = 0; i < 300; i += 3) {
        index.erase(tokens[i]);
    }

    std::vector<std::string> fresh;
    for(int i = 0; i < 100; i++) {
        fresh.push_back("new" + std::to_string(5000 + i) + "abc");
    }
    for(const auto& t: fresh) {
        index.insert(t);
    }

    ASSERT_EQ(300u - 100u + 100u, index.num_tokens());
    ASSERT_EQ(300u, search(index, "abc").size());
    ASSERT_EQ(100u, search(index, "new").size());
    ASSERT_EQ(200u, search(index, "tok").size());
}

TEST(TrigramIndexTest, PostingsCompressAndDecompress) {
    // "abc" is shared by every token: its ids move to a compressed list past COMPACT_POSTINGS_MAX and back once
    // enough tokens are erased
    const size_t n = trigram_index_t::COMPACT_POSTINGS_MAX * 4;
    std::vector<std::string> tokens;
    for(size_t i = 0; i < n; i++) {
        tokens.push_back("abc" + std::to_string(100000 + i));
    }

    trigram_index_t index;
    for(size_t i = 0; i < trigram_index_t::COMPACT_POSTINGS_MAX; i++) {
        index.insert(tokens[i]);
    }
    ASSERT_EQ(0u, index.num_compressed_trigrams());

    for(size_t i = trigram_index_t::COMPACT_POSTINGS_MAX; i < n; i++) {
        index.insert(tokens[i]);
    }
    ASSERT_GT(index.num_compressed_trigrams(), 0u);
    ASSERT_EQ(n, search(index, "abc").size());
    ASSERT_EQ((std::vector<std::string>{"abc100123"}), search(index, "c100123"));

    // erase all but COMPACT_POSTINGS_MIN tokens: every list is back to a plain array, results stay exact
    for(size_t i = trigram_index_t::COMPACT_POSTINGS_MIN; i < n; i++) {
        index.erase(tokens[i]);
    }
    ASSERT_EQ(0u, index.num_compressed_trigrams());
    ASSERT_EQ(trigram_index_t::COMPACT_POSTINGS_MIN, search(index, "abc").size());

    // and grows back into a compressed list, reusing recycled ids
    for(size_t i = trigram_index_t::COMPACT_POSTINGS_MIN; i < n; i++) {
        index.insert(tokens[i]);
    }
    ASSERT_GT(index.num_compressed_trigrams(), 0u);
    ASSERT_EQ(n, search(index, "abc").size());
}

TEST(TrigramIndexTest, RecycledIdsInsideCompressedLists) {
    // ids freed in the middle of a compressed list are reused by later tokens and must land in order
    const size_t n = trigram_index_t::COMPACT_POSTINGS_MAX * 8;
    std::vector<std::string> tokens, fresh;
    for(size_t i = 0; i < n; i++) {
        tokens.push_back("xyz" + std::to_string(200000 + i));
    }

    trigram_index_t index;
    for(const auto& t: tokens) {
        index.insert(t);
    }
    for(size_t i = 0; i < n; i += 2) {
        index.erase(tokens[i]);
    }
    for(size_t i = 0; i < n / 2; i++) {
        fresh.push_back("xyz" + std::to_string(900000 + i));
    }
    for(const auto& t: fresh) {
        index.insert(t);
    }

    ASSERT_EQ(n, index.num_tokens());
    ASSERT_EQ(n, search(index, "xyz").size());
    ASSERT_EQ(n / 2, search(index, "xyz9").size());
    for(size_t i = 1; i < n; i += 2) {
        ASSERT_TRUE(index.contains(tokens[i]));
    }
}
