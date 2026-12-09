#include "trigram_index.h"
#include <algorithm>
#include <iterator>

bool trigram_index_t::infix_match(const std::string& token, const std::string& query,
                                  const size_t max_extra_prefix, const size_t max_extra_suffix) {
    auto start_index = token.find(query);
    return start_index != std::string::npos && start_index <= max_extra_prefix &&
           (token.size() - (start_index + query.size())) <= max_extra_suffix;
}

void trigram_index_t::extract_trigrams(const std::string& str, std::vector<uint32_t>& trigrams) {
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

void trigram_index_t::insert(const std::string& token) {
    if(token.size() < TRIGRAM_LEN || token_to_id.count(std::string_view(token)) != 0) {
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

    token_to_id.emplace(std::string_view(id_to_token[token_id]), token_id);

    std::vector<uint32_t> trigrams;
    extract_trigrams(token, trigrams);

    for(uint32_t trigram: trigrams) {
        auto& ids = trigram_to_token_ids[trigram];
        if(ids.empty() || ids.back() < token_id) {
            // common case: fresh ids are the largest so far
            ids.push_back(token_id);
        } else {
            // recycled id
            ids.insert(std::lower_bound(ids.begin(), ids.end(), token_id), token_id);
        }
    }
}

void trigram_index_t::erase(const std::string& token) {
    auto token_it = token_to_id.find(std::string_view(token));
    if(token_it == token_to_id.end()) {
        return;
    }

    const uint32_t token_id = token_it->second;
    token_to_id.erase(token_it);

    // release the string's heap buffer (if any) and recycle the slot
    std::string().swap(id_to_token[token_id]);
    free_ids.push_back(token_id);

    std::vector<uint32_t> trigrams;
    extract_trigrams(token, trigrams);

    for(uint32_t trigram: trigrams) {
        auto list_it = trigram_to_token_ids.find(trigram);
        if(list_it == trigram_to_token_ids.end()) {
            continue;
        }

        auto& ids = list_it->second;
        auto id_it = std::lower_bound(ids.begin(), ids.end(), token_id);
        if(id_it != ids.end() && *id_it == token_id) {
            ids.erase(id_it);
        }

        if(ids.empty()) {
            trigram_to_token_ids.erase(list_it);
        }
    }
}

bool trigram_index_t::contains(const std::string& token) const {
    return token_to_id.count(std::string_view(token)) != 0;
}

bool trigram_index_t::search(const std::string& query, const size_t max_extra_prefix, const size_t max_extra_suffix,
                             const std::function<void(const std::string&)>& on_match,
                             const std::function<bool()>& should_stop) const {
    if(query.size() < TRIGRAM_LEN) {
        return false;
    }

    std::vector<uint32_t> trigrams;
    extract_trigrams(query, trigrams);

    std::vector<const std::vector<uint32_t>*> lists;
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

    std::vector<uint32_t> candidates = *lists[0];
    std::vector<uint32_t> scratch;

    for(size_t i = 1; i < lists.size() && !candidates.empty(); i++) {
        scratch.clear();
        std::set_intersection(candidates.begin(), candidates.end(), lists[i]->begin(), lists[i]->end(),
                              std::back_inserter(scratch));
        candidates.swap(scratch);
    }

    // trigram containment is necessary but not sufficient: e.g. "abcxbcd" contains both trigrams of "abcd"
    // ("abc", "bcd") without containing "abcd" -- so always verify with an actual substring check
    size_t num_verified = 0;
    for(uint32_t token_id: candidates) {
        if(should_stop && ((++num_verified) % (1 << 12)) == 0 && should_stop()) {
            break;
        }

        const std::string& token = id_to_token[token_id];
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
