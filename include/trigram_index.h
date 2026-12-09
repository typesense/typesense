#pragma once

#include <cstdint>
#include <functional>
#include <string>
#include <string_view>
#include <vector>
#include "sparsepp.h"

class id_list_t;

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
 * A trigram's token ids are kept as a plain sorted array while short (up to COMPACT_POSTINGS_MAX ids) and in a
 * compressed id_list_t (blocks of frame-of-reference encoded ids) once longer. Most trigrams are rare and stay
 * compact, while the long lists of common trigrams (e.g. hex digits in hashes/UUIDs) compress well.
 *
 * Tokens are not copied: the index keeps a view of the caller's bytes. Index passes the token key held by the field's
 * ART leaf, which stays at the same address until the token is deleted from the tree. The caller must therefore keep
 * a token's bytes alive and unchanged until it has called erase() for that token.
 *
 * Not thread-safe: callers must serialize writes against reads (Index guards this with its shared mutex).
 */
class trigram_index_t {
public:
    static constexpr size_t TRIGRAM_LEN = 3;

    // a trigram's ids move to a compressed list once there are more than this many of them...
    static constexpr size_t COMPACT_POSTINGS_MAX = 64;
    // ...and back to a plain array once they shrink to this many (hysteresis avoids flip-flopping)
    static constexpr size_t COMPACT_POSTINGS_MIN = COMPACT_POSTINGS_MAX / 2;
    static constexpr uint16_t POSTINGS_BLOCK_SIZE = 256;
    // during intersection, a list is probed id by id (instead of decoded and merged) when it is more than this many
    // times longer than the current candidates
    static constexpr size_t RANDOM_ACCESS_RATIO = 32;

    trigram_index_t() = default;
    ~trigram_index_t();
    trigram_index_t(const trigram_index_t&) = delete;
    trigram_index_t& operator=(const trigram_index_t&) = delete;

    // Matches `query` inside `token` honoring the max extra prefix/suffix (in bytes) constraints.
    // Shared with the brute-force infix scan so both paths have identical semantics.
    static bool infix_match(std::string_view token, std::string_view query,
                            size_t max_extra_prefix, size_t max_extra_suffix);

    // Appends the distinct trigrams of `str` (sorted) to `trigrams`.
    static void extract_trigrams(std::string_view str, std::vector<uint32_t>& trigrams);

    // Adds `token` to the index, keeping a view of its bytes (see class comment). No-op if it is already present.
    void insert(std::string_view token);

    // Removes `token` from the index. No-op if it is absent. Must be called before the token's bytes are released.
    void erase(std::string_view token);

    bool contains(std::string_view token) const;

    // Returns false if the query is too short to be served by the index (caller should fall back to a full scan).
    // Otherwise, invokes `on_match` for every indexed token that matches `query` (see `infix_match`).
    // `should_stop` is polled periodically during verification so that long-running searches can be cut off.
    bool search(std::string_view query, size_t max_extra_prefix, size_t max_extra_suffix,
                const std::function<void(std::string_view)>& on_match,
                const std::function<bool()>& should_stop = nullptr) const;

    size_t num_tokens() const;

    size_t num_trigrams() const;

    // number of trigrams whose ids are held in a compressed list (for tests and stats)
    size_t num_compressed_trigrams() const;

private:
    // The ids of the tokens containing one trigram: a sorted `compact` array while short, or a compressed `full`
    // list once longer than COMPACT_POSTINGS_MAX. Values are moved around by the hash map, so this is a plain
    // aggregate: `full` is owned by the trigram index, which releases it explicitly.
    struct postings_t {
        std::vector<uint32_t> compact;
        id_list_t* full = nullptr;

        size_t size() const;
        void add(uint32_t id);
        void remove(uint32_t id);
        bool contains(uint32_t id) const;
        void ids(std::vector<uint32_t>& out) const;
        void release();
    };

    // token id => view of the token bytes owned by the caller. Slots of erased tokens are recycled via `free_ids`.
    std::vector<std::string_view> id_to_token;
    std::vector<uint32_t> free_ids;

    spp::sparse_hash_map<std::string_view, uint32_t> token_to_id;

    // trigram => ids of tokens containing it
    spp::sparse_hash_map<uint32_t, postings_t> trigram_to_token_ids;
};
