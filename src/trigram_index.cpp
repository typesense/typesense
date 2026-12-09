#include "trigram_index.h"
#include <algorithm>
#include <iterator>
#include "id_list.h"

size_t trigram_index_t::postings_t::size() const {
    return full != nullptr ? full->num_ids() : compact.size();
}

void trigram_index_t::postings_t::add(uint32_t id) {
    if(full != nullptr) {
        full->upsert(id);
        return;
    }

    if(compact.empty() || compact.back() < id) {
        // common case: fresh ids are the largest so far
        compact.push_back(id);
    } else {
        auto it = std::lower_bound(compact.begin(), compact.end(), id);
        if(it != compact.end() && *it == id) {
            return;
        }
        compact.insert(it, id);  // recycled id
    }

    if(compact.size() > COMPACT_POSTINGS_MAX) {
        full = new id_list_t(POSTINGS_BLOCK_SIZE);
        for(uint32_t compact_id: compact) {
            full->upsert(compact_id);
        }
        std::vector<uint32_t>().swap(compact);
    }
}

void trigram_index_t::postings_t::remove(uint32_t id) {
    if(full != nullptr) {
        full->erase(id);
        if(full->num_ids() <= COMPACT_POSTINGS_MIN) {
            compact.clear();  // id_list_t::uncompress appends
            full->uncompress(compact);
            delete full;
            full = nullptr;
        }
        return;
    }

    auto it = std::lower_bound(compact.begin(), compact.end(), id);
    if(it != compact.end() && *it == id) {
        compact.erase(it);
    }
}

bool trigram_index_t::postings_t::contains(uint32_t id) const {
    if(full != nullptr) {
        return full->contains(id);
    }
    return std::binary_search(compact.begin(), compact.end(), id);
}

void trigram_index_t::postings_t::ids(std::vector<uint32_t>& out) const {
    if(full != nullptr) {
        out.clear();  // id_list_t::uncompress appends
        full->uncompress(out);
    } else {
        out = compact;
    }
}

void trigram_index_t::postings_t::release() {
    delete full;
    full = nullptr;
    std::vector<uint32_t>().swap(compact);
}

trigram_index_t::~trigram_index_t() {
    for(auto& kv: trigram_to_token_ids) {
        kv.second.release();
    }
}

bool trigram_index_t::infix_match(std::string_view token, std::string_view query,
                                  const size_t max_extra_prefix, const size_t max_extra_suffix) {
    auto start_index = token.find(query);
    return start_index != std::string_view::npos && start_index <= max_extra_prefix &&
           (token.size() - (start_index + query.size())) <= max_extra_suffix;
}

void trigram_index_t::extract_trigrams(std::string_view str, std::vector<uint32_t>& trigrams) {
    if(str.size() < TRIGRAM_LEN) {
        return;
    }

    const size_t start = trigrams.size();
    const auto* bytes = reinterpret_cast<const unsigned char*>(str.data());

    for(size_t i = 0; i + TRIGRAM_LEN <= str.size(); i++) {
        trigrams.push_back((uint32_t(bytes[i]) << 16) | (uint32_t(bytes[i+1]) << 8) | uint32_t(bytes[i+2]));
    }

    std::sort(trigrams.begin() + start, trigrams.end());
    trigrams.erase(std::unique(trigrams.begin() + start, trigrams.end()), trigrams.end());
}

void trigram_index_t::insert(std::string_view token) {
    if(token.size() < TRIGRAM_LEN || token_to_id.count(token) != 0) {
        // tokens shorter than a trigram can only match queries shorter than a trigram, which are never served
        // by this index, so we don't need to store them
        return;
    }

    uint32_t token_id;
    if(!free_ids.empty()) {
        token_id = free_ids.back();
        free_ids.pop_back();
        id_to_token[token_id] = token;
    } else {
        token_id = id_to_token.size();
        id_to_token.push_back(token);
    }

    token_to_id.emplace(token, token_id);

    std::vector<uint32_t> trigrams;
    extract_trigrams(token, trigrams);

    for(uint32_t trigram: trigrams) {
        trigram_to_token_ids[trigram].add(token_id);
    }
}

void trigram_index_t::erase(std::string_view token) {
    auto token_it = token_to_id.find(token);
    if(token_it == token_to_id.end()) {
        return;
    }

    const uint32_t token_id = token_it->second;

    // `token` may be a different buffer holding the same bytes as the indexed view: either works for trigrams
    std::vector<uint32_t> trigrams;
    extract_trigrams(token, trigrams);

    token_to_id.erase(token_it);
    id_to_token[token_id] = std::string_view();
    free_ids.push_back(token_id);

    for(uint32_t trigram: trigrams) {
        auto list_it = trigram_to_token_ids.find(trigram);
        if(list_it == trigram_to_token_ids.end()) {
            continue;
        }

        auto& postings = list_it->second;
        postings.remove(token_id);

        if(postings.size() == 0) {
            postings.release();
            trigram_to_token_ids.erase(list_it);
        }
    }
}

bool trigram_index_t::contains(std::string_view token) const {
    return token_to_id.count(token) != 0;
}

bool trigram_index_t::search(std::string_view query, const size_t max_extra_prefix, const size_t max_extra_suffix,
                             const std::function<void(std::string_view)>& on_match,
                             const std::function<bool()>& should_stop) const {
    if(query.size() < TRIGRAM_LEN) {
        return false;
    }

    std::vector<uint32_t> trigrams;
    extract_trigrams(query, trigrams);

    std::vector<const postings_t*> lists;
    lists.reserve(trigrams.size());

    for(uint32_t trigram: trigrams) {
        auto list_it = trigram_to_token_ids.find(trigram);
        if(list_it == trigram_to_token_ids.end()) {
            // some trigram of the query is not present in any token: no matches possible
            return true;
        }
        lists.push_back(&list_it->second);
    }

    // intersect smallest lists first to shrink the candidate set as fast as possible
    std::sort(lists.begin(), lists.end(), [](const auto* a, const auto* b) { return a->size() < b->size(); });

    std::vector<uint32_t> candidates;
    lists[0]->ids(candidates);

    std::vector<uint32_t> list_ids;
    std::vector<uint32_t> scratch;

    for(size_t i = 1; i < lists.size() && !candidates.empty(); i++) {
        const postings_t* list = lists[i];

        if(candidates.size() * RANDOM_ACCESS_RATIO >= list->size()) {
            // many candidates relative to the list: decoding it once and merging is cheaper than random access
            list->ids(list_ids);
            scratch.clear();
            std::set_intersection(candidates.begin(), candidates.end(), list_ids.begin(), list_ids.end(),
                                  std::back_inserter(scratch));
            candidates.swap(scratch);
        } else {
            // few candidates left (the common case after the first lists): probe the list for each of them
            candidates.erase(std::remove_if(candidates.begin(), candidates.end(),
                                            [list](uint32_t id) { return !list->contains(id); }),
                             candidates.end());
        }
    }

    // trigram containment is necessary but not sufficient: e.g. "abcxbcd" contains both trigrams of "abcd"
    // ("abc", "bcd") without containing "abcd" -- so always verify with an actual substring check
    size_t num_verified = 0;
    for(uint32_t token_id: candidates) {
        if(should_stop && ((++num_verified) % (1 << 12)) == 0 && should_stop()) {
            break;
        }

        std::string_view token = id_to_token[token_id];
        if(infix_match(token, query, max_extra_prefix, max_extra_suffix)) {
            on_match(token);
        }
    }

    return true;
}

size_t trigram_index_t::num_tokens() const {
    return token_to_id.size();
}

size_t trigram_index_t::num_trigrams() const {
    return trigram_to_token_ids.size();
}

size_t trigram_index_t::num_compressed_trigrams() const {
    size_t n = 0;
    for(const auto& kv: trigram_to_token_ids) {
        n += (kv.second.full != nullptr);
    }
    return n;
}
