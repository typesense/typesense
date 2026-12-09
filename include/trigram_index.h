#pragma once

#include <cstdint>
#include <deque>
#include <string>
#include <string_view>
#include <vector>
#include <functional>
#include "sparsepp.h"

/*
 * Trigram index used to accelerate infix (substring) searches, similar in spirit to PostgreSQL's pg_trgm GIN index
 * and Elasticsearch's `wildcard` field.
 *
 * Every unique token of a field is assigned an internal id and decomposed into its (byte level) trigrams. For each
 * trigram, we maintain a sorted list of the ids of the tokens that contain it. To find tokens containing a query `q`,
 * the posting lists of all trigrams of `q` are intersected (smallest first), and the surviving candidates are then
 * verified with a real substring check. This replaces a full scan over every unique token of the field.
 *
 * Trigrams are computed over raw UTF-8 bytes rather than code points: if `q` is a substring of `t` byte-wise, every
 * byte trigram of `q` is also a byte trigram of `t`, so no matches are lost. Queries shorter than 3 bytes have no
 * trigrams and cannot be served by this index -- callers must fall back to a scan.
 *
 * Not thread-safe: callers must serialize writes against reads (Index guards this with its shared mutex).
 */
class trigram_index_t {
public:
    static constexpr size_t TRIGRAM_LEN = 3;

    // Matches `query` inside `token` honoring the max extra prefix/suffix (in bytes) constraints.
    // Shared with the brute-force infix scan so both paths have identical semantics.
    static bool infix_match(const std::string& token, const std::string& query,
                            size_t max_extra_prefix, size_t max_extra_suffix);

    // Appends the distinct trigrams of `str` (sorted) to `trigrams`.
    static void extract_trigrams(const std::string& str, std::vector<uint32_t>& trigrams);

    // Adds `token` to the index. No-op if it is already present.
    void insert(const std::string& token);

    // Removes `token` from the index. No-op if it is absent.
    void erase(const std::string& token);

    bool contains(const std::string& token) const;

    // Returns false if the query is too short to be served by the index (caller should fall back to a full scan).
    // Otherwise, invokes `on_match` for every indexed token that matches `query` (see `infix_match`).
    // `should_stop` is polled periodically during verification so that long-running searches can be cut off.
    bool search(const std::string& query, size_t max_extra_prefix, size_t max_extra_suffix,
                const std::function<void(const std::string&)>& on_match,
                const std::function<bool()>& should_stop = nullptr) const;

    size_t num_tokens() const;

    size_t num_trigrams() const;

private:
    // Token strings are stored exactly once, here, indexed by token id. A deque never relocates existing elements on
    // growth, so the string_view keys of `token_to_id` stay valid. Slots of erased tokens are recycled via `free_ids`.
    std::deque<std::string> id_to_token;
    std::vector<uint32_t> free_ids;

    spp::sparse_hash_map<std::string_view, uint32_t> token_to_id;

    // trigram => sorted ids of tokens containing it
    spp::sparse_hash_map<uint32_t, std::vector<uint32_t>> trigram_to_token_ids;
};
