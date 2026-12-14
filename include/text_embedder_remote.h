#pragma once

#include <vector>
#include <string>
#include <mutex>
#include "http_client.h"
#include "raft_server.h"
#include "option.h"
#include "lru/lru.hpp"


struct embedding_res_t {
    std::vector<float> embedding;
    nlohmann::json error = nlohmann::json::object();
    int status_code;
    bool success;

    embedding_res_t() : success(false) {} 

    embedding_res_t(const std::vector<float>& embedding) : embedding(embedding), success(true) {}

    embedding_res_t(int status_code, const nlohmann::json& error) : error(error), success(false), status_code(status_code) {}

    bool operator!=(const embedding_res_t& other) const {
        return !(*this == other);
    }

    bool operator==(const embedding_res_t& other) const {
        if(success != other.success) {
            return false;
        }
        
        if(embedding.size() != other.embedding.size()) {
            return false;
        }

        for(size_t i = 0; i < embedding.size(); i++) {
            if(embedding[i] != other.embedding[i]) {
                return false;
            }
        }
        return true;
    }
};



class RemoteEmbedder {
    protected:
        static Option<bool> validate_string_properties(const nlohmann::json& model_config, const std::vector<std::string>& properties);
        static inline ReplicationState* raft_server = nullptr;
        std::shared_mutex mutex;
    public:
        static inline LRU::Cache<std::string, embedding_res_t> cache = LRU::Cache<std::string, embedding_res_t>(100);
        static inline std::shared_mutex cache_mutex;

        static long call_remote_api(const std::string& method, const std::string& url, const std::string& req_body, std::string& res_body, std::map<std::string, std::string>& res_headers, std::unordered_map<std::string, std::string>& req_headers);
        virtual nlohmann::json get_error_json(const nlohmann::json& req_body, long res_code, const std::string& res_body) = 0;
        virtual embedding_res_t embed_query(const std::string& text, const size_t remote_embedder_timeout_ms = 5000, const size_t remote_embedding_num_tries = 2) = 0;
        virtual std::vector<embedding_res_t> embed_documents(const std::vector<std::string>& inputs, const size_t remote_embedding_batch_size = 200,
                                                         const size_t remote_embedding_timeout_ms = 60000, const size_t remote_embedding_num_tries = 2) = 0;
        static const std::string get_model_key(const nlohmann::json& model_config, size_t num_dims = 0);
        static void init(ReplicationState* rs) {
            raft_server = rs;
        }
        virtual ~RemoteEmbedder() = default;
        virtual bool update_api_key(const std::string& api_key) = 0;
        static ReplicationState* get_raft_server() {
            return raft_server;
        }
};

class AzureEmbedder : public RemoteEmbedder {
    private:
        std::string azure_url, api_key;
        bool has_custom_dims;
        size_t num_dims;

    public:
        AzureEmbedder(const std::string& azure_url, const std::string& api_key, const size_t num_dims, const bool has_custom_dims);
        static Option<bool> is_model_valid(const nlohmann::json& model_config, size_t& num_dims, const bool has_custom_dims);
        embedding_res_t embed_query(const std::string& text, const size_t remote_embedder_timeout_ms = 5000, const size_t remote_embedding_num_tries = 2) override;
        std::vector<embedding_res_t> embed_documents(const std::vector<std::string>& inputs, const size_t remote_embedding_batch_size = 200,
                                                 const size_t remote_embedding_timeout_ms = 60000, const size_t remote_embedding_num_tries = 2) override;
        nlohmann::json get_error_json(const nlohmann::json& req_body, long res_code, const std::string& res_body) override;
        static std::string get_model_key(const nlohmann::json& model_config, size_t num_dims = 0);
        bool update_api_key(const std::string& api_key) override {
            std::lock_guard<std::shared_mutex> lock(mutex);
            this->api_key = api_key;
            return true;
        }
};


class OpenAIEmbedder : public RemoteEmbedder {
    private: 
        std::string api_key;
        std::string openai_model_path;
        std::string openai_create_embedding_suffix;
        static constexpr char* OPENAI_CREATE_EMBEDDING = "v1/embeddings";
        bool has_custom_dims;
        size_t num_dims;
        std::string openai_url = "https://api.openai.com";

        static std::string get_openai_create_embedding_url(const std::string& openai_url, const std::string& openai_create_embedding_suffix = "") {
            return openai_url.back() == '/' ? openai_url + OPENAI_CREATE_EMBEDDING : openai_url + "/" + openai_create_embedding_suffix;
        }
        
        static std::string get_embedding_url_for_config(const std::string& openai_url, const std::string& openai_path) {
            if (openai_url != "https://api.openai.com") {
                // For custom URLs, check if they already contain the expected path
                if (openai_url.find("/v1/embeddings") != std::string::npos) {
                    return openai_url;
                } else if (openai_url.find("/v1") != std::string::npos) {
                    return openai_url + "/embeddings";
                } else {
                    return openai_url + "/v1/embeddings";
                }
            } else {
                return get_openai_create_embedding_url(openai_url, openai_path);
            }
        }
        
        std::string get_embedding_url() const {
            return get_embedding_url_for_config(openai_url, openai_create_embedding_suffix);
        }
        friend class AzureEmbedder;
        enum OpenAIEmbedderType {
            OPENAI,
            AZURE_OPENAI
        };
        static std::vector<embedding_res_t> embed_documents(const std::string url, const std::vector<std::string>& inputs, const size_t remote_embedding_timeout_ms, const size_t remote_embedding_num_tries, const std::string& api_key, const size_t num_dims, const bool has_custom_dims, const std::string& model_name, const OpenAIEmbedderType embedder_type);
        static embedding_res_t embed_query(const std::string url, const std::string& text, const size_t remote_embedder_timeout_ms, const size_t remote_embedding_num_tries, const std::string& api_key, const size_t num_dims, const bool has_custom_dims, const std::string& model_name, const OpenAIEmbedderType embedder_type);
        static nlohmann::json get_error_json(const nlohmann::json& req_body, long res_code, const std::string& res_body, const std::string& url);
    public:
        OpenAIEmbedder(const std::string& openai_model_path, const std::string& api_key, const size_t num_dims, const bool has_custom_dims, const nlohmann::json& model_config);
        static Option<bool> is_model_valid(const nlohmann::json& model_config, size_t& num_dims, const bool has_custom_dims);
        embedding_res_t embed_query(const std::string& text, const size_t remote_embedder_timeout_ms = 5000, const size_t remote_embedding_num_tries = 2) override;
        std::vector<embedding_res_t> embed_documents(const std::vector<std::string>& inputs, const size_t remote_embedding_batch_size = 200,
                                                 const size_t remote_embedding_timeout_ms = 60000, const size_t remote_embedding_num_tries = 2) override;
        nlohmann::json get_error_json(const nlohmann::json& req_body, long res_code, const std::string& res_body) override;
        static std::string get_model_key(const nlohmann::json& model_config, size_t num_dims = 0);

        bool update_api_key(const std::string& apikey) override {
            std::lock_guard<std::shared_mutex> lock(mutex);
            api_key = apikey;
            return true;
        }
};


class GoogleEmbedder : public RemoteEmbedder {
    private:
        // only support this model for now
        inline static const char* SUPPORTED_MODEL = "embedding-gecko-001";
        inline static constexpr short GOOGLE_EMBEDDING_DIM = 768;
        inline static constexpr char* GOOGLE_CREATE_EMBEDDING = "https://generativelanguage.googleapis.com/v1beta2/models/embedding-gecko-001:embedText?key=";
        std::string google_api_key;
    public:
        GoogleEmbedder(const std::string& google_api_key);
        static Option<bool> is_model_valid(const nlohmann::json& model_config, size_t& num_dims, const bool has_custom_dims);
        embedding_res_t embed_query(const std::string& text, const size_t remote_embedder_timeout_ms = 5000, const size_t remote_embedding_num_tries = 2) override;
        std::vector<embedding_res_t> embed_documents(const std::vector<std::string>& inputs, const size_t remote_embedding_batch_size = 200,
                                                 const size_t remote_embedding_timeout_ms = 60000, const size_t remote_embedding_num_tries = 2) override;
        nlohmann::json get_error_json(const nlohmann::json& req_body, long res_code, const std::string& res_body) override;
        static std::string get_model_key(const nlohmann::json& model_config, size_t num_dims = 0);
        bool update_api_key(const std::string& apikey) override {
            std::lock_guard<std::shared_mutex> lock(mutex);
            google_api_key = apikey;
            return true;
        }
};



class GCPEmbedder : public RemoteEmbedder {
    private:
        std::string project_id;
        std::string access_token;
        std::string refresh_token;
        std::string client_id;
        std::string client_secret;
        std::string model_name;
        std::string document_task;
        std::string query_task;
        std::string region;
        bool has_custom_dims;
        size_t num_dims;
        enum class AuthType { OAUTH_REFRESH_TOKEN, SERVICE_ACCOUNT_KEY };
        AuthType auth_type = AuthType::OAUTH_REFRESH_TOKEN;
        // service account state (used when SERVICE_ACCOUNT_KEY)
        std::string sa_client_email;
        std::string sa_private_key_pem;
        std::string sa_token_uri;
        long long token_expires_at_epoch = 0;
        inline static const std::string GCP_EMBEDDING_BASE_URL = "-aiplatform.googleapis.com/v1/projects/";
        inline static const std::string GCP_EMBEDDING_PATH_BEFORE_REGION = "/locations/";
        inline static const std::string GCP_EMBEDDING_PATH_AFTER_REGION = "/publishers/google/models/";
        inline static const std::string GCP_EMBEDDING_PREDICT = ":predict";
        inline static const std::string GCP_AUTH_TOKEN_URL = "https://oauth2.googleapis.com/token";
        inline static const std::string GCP_DEFAULT_REGION = "us-central1";
        static Option<std::string> generate_access_token(const std::string& refresh_token, const std::string& client_id, const std::string& client_secret);
        static std::string get_gcp_embedding_url(const std::string& project_id, const std::string& model_name, const std::string& region) {
            return "https://" + region + GCP_EMBEDDING_BASE_URL + project_id + GCP_EMBEDDING_PATH_BEFORE_REGION + region + GCP_EMBEDDING_PATH_AFTER_REGION + model_name + GCP_EMBEDDING_PREDICT;
        }
        // service account helpers
        static void normalize_pem_newlines(std::string& pem);
        static std::string base64url_encode(const std::string& input);
        static Option<std::string> sign_jwt_rs256(const std::string& message, const std::string& private_key_pem);
        static Option<std::pair<std::string,long long>> mint_sa_access_token_once(const std::string& client_email, const std::string& private_key_pem, const std::string& token_uri);
        Option<std::string> ensure_access_token(bool force_refresh = false);
    public: 
        GCPEmbedder(const std::string& project_id, const std::string& model_name, const std::string& access_token, 
                    const std::string& refresh_token, const std::string& client_id, const std::string& client_secret, const bool has_custom_dims = false, const size_t num_dims = 0,
                    const std::string& document_task = "RETRIEVAL_DOCUMENT", const std::string& query_task = "RETRIEVAL_QUERY", const std::string& region = "us-central1");
        GCPEmbedder(const std::string& project_id, const std::string& model_name, const nlohmann::json& service_account,
                    const bool has_custom_dims, const size_t num_dims, const std::string& document_task, const std::string& query_task, const std::string& region);
        static Option<bool> is_model_valid(const nlohmann::json& model_config, size_t& num_dims, const bool has_custom_dims);
        embedding_res_t embed_query(const std::string& text, const size_t remote_embedder_timeout_ms = 5000, const size_t remote_embedding_num_tries = 2) override;
        std::vector<embedding_res_t> embed_documents(const std::vector<std::string>& inputs, const size_t remote_embedding_batch_size = 200,
                                                 const size_t remote_embedding_timeout_ms = 60000, const size_t remote_embedding_num_tries = 2) override;
        nlohmann::json get_error_json(const nlohmann::json& req_body, long res_code, const std::string& res_body) override;
        static std::string get_model_key(const nlohmann::json& model_config, size_t num_dims = 0);
        bool update_api_key(const std::string& api_key) override {
            return true;
        }
};


// Voyage AI text embedding models, addressed as `voyage/<model>`.
// Contextualized models (`voyage/voyage-context-*`) use a separate endpoint but still produce
// exactly one vector per input.
class VoyageEmbedder : public RemoteEmbedder {
    public:
        struct model_spec_t {
            const char* name;
            size_t default_dims;
            std::vector<size_t> supported_dims;
            bool contextualized;
        };

        static constexpr size_t MAX_INPUTS_PER_REQUEST = 1000;
        static constexpr size_t CONTEXTUALIZED_CHUNK_SIZE = 32000;

    private:
        static constexpr const char* VOYAGE_EMBEDDINGS_URL = "https://api.voyageai.com/v1/embeddings";
        static constexpr const char* VOYAGE_CONTEXTUALIZED_EMBEDDINGS_URL = "https://api.voyageai.com/v1/contextualizedembeddings";

        std::string api_key;
        const model_spec_t& spec;
        bool has_custom_dims;
        size_t num_dims;

        // Typesense version for `X-Voyage-Wrapper`, set once at server start.
        static inline std::string typesense_version;

        std::string get_url() const;

    public:
        static void set_typesense_version(const std::string& version) {
            typesense_version = version;
        }

        // Headers of a Voyage request. `X-Voyage-Model` is read from the request body so it always equals the
        // body's `model`. `X-Voyage-Wrapper` (`typesense/<version>`) is left out when the version is not known,
        // as it is optional. The User-Agent is the one of Typesense's HTTP client, never a `voyageai-*` one.
        static std::unordered_map<std::string, std::string> build_headers(const std::string& api_key,
                                                                          const nlohmann::json& req_body,
                                                                          const size_t timeout_ms,
                                                                          const size_t num_tries);

        VoyageEmbedder(const std::string& model_name, const std::string& api_key, const size_t num_dims,
                       const bool has_custom_dims);

        // Returns nullptr for a model that is not in the catalogue.
        static const model_spec_t* find_model(const std::string& model_name_without_namespace);

        static Option<bool> is_model_valid(const nlohmann::json& model_config, size_t& num_dims, const bool has_custom_dims);

        // Request body for `embeddings` or, for contextualized models, `contextualizedembeddings`.
        static nlohmann::json build_request(const model_spec_t& spec, const std::vector<std::string>& inputs,
                                            const bool is_query, const bool has_custom_dims, const size_t num_dims);

        // Validates a response and returns one result per input, in input order (the response `index` decides
        // the position). A structurally wrong response is an error for the whole batch: wrong count, duplicate
        // index or wrong dimension. For contextualized models an input that came back with more or fewer than
        // one chunk fails on its own, the rest of the batch keeps its vectors.
        static Option<std::vector<embedding_res_t>> parse_response(const model_spec_t& spec, const std::string& res_body,
                                                                   const size_t num_inputs, const size_t num_dims);

        // Voyage error bodies look like {"detail": "<text>"}; falls back to the raw body.
        static std::string get_error_detail(const std::string& res_body);

        // Half-open [begin, end) index ranges of at most `batch_size` (and never more than
        // MAX_INPUTS_PER_REQUEST) inputs each, in input order.
        static std::vector<std::pair<size_t, size_t>> split_batches(const size_t num_inputs, const size_t batch_size);

        embedding_res_t embed_query(const std::string& text, const size_t remote_embedder_timeout_ms = 5000, const size_t remote_embedding_num_tries = 2) override;
        std::vector<embedding_res_t> embed_documents(const std::vector<std::string>& inputs, const size_t remote_embedding_batch_size = 200,
                                                 const size_t remote_embedding_timeout_ms = 60000, const size_t remote_embedding_num_tries = 2) override;
        nlohmann::json get_error_json(const nlohmann::json& req_body, long res_code, const std::string& res_body) override;
        static std::string get_model_key(const nlohmann::json& model_config, size_t num_dims = 0);
        bool update_api_key(const std::string& apikey) override {
            std::lock_guard<std::shared_mutex> lock(mutex);
            api_key = apikey;
            return true;
        }
};
