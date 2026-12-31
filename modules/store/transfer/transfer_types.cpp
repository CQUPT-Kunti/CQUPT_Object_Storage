#include "store/transfer/transfer_types.h"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <utility>

namespace storedemo
{
    namespace
    {
        constexpr std::size_t kSha256DigestBytes = 32U;
        constexpr std::array<std::uint32_t, 8> kSha256InitialState = {
            0x6a09e667U, 0xbb67ae85U, 0x3c6ef372U, 0xa54ff53aU,
            0x510e527fU, 0x9b05688cU, 0x1f83d9abU, 0x5be0cd19U};
        constexpr std::array<std::uint32_t, 64> kSha256RoundConstants = {
            0x428a2f98U, 0x71374491U, 0xb5c0fbcfU, 0xe9b5dba5U,
            0x3956c25bU, 0x59f111f1U, 0x923f82a4U, 0xab1c5ed5U,
            0xd807aa98U, 0x12835b01U, 0x243185beU, 0x550c7dc3U,
            0x72be5d74U, 0x80deb1feU, 0x9bdc06a7U, 0xc19bf174U,
            0xe49b69c1U, 0xefbe4786U, 0x0fc19dc6U, 0x240ca1ccU,
            0x2de92c6fU, 0x4a7484aaU, 0x5cb0a9dcU, 0x76f988daU,
            0x983e5152U, 0xa831c66dU, 0xb00327c8U, 0xbf597fc7U,
            0xc6e00bf3U, 0xd5a79147U, 0x06ca6351U, 0x14292967U,
            0x27b70a85U, 0x2e1b2138U, 0x4d2c6dfcU, 0x53380d13U,
            0x650a7354U, 0x766a0abbU, 0x81c2c92eU, 0x92722c85U,
            0xa2bfe8a1U, 0xa81a664bU, 0xc24b8b70U, 0xc76c51a3U,
            0xd192e819U, 0xd6990624U, 0xf40e3585U, 0x106aa070U,
            0x19a4c116U, 0x1e376c08U, 0x2748774cU, 0x34b0bcb5U,
            0x391c0cb3U, 0x4ed8aa4aU, 0x5b9cca4fU, 0x682e6ff3U,
            0x748f82eeU, 0x78a5636fU, 0x84c87814U, 0x8cc70208U,
            0x90befffaU, 0xa4506cebU, 0xbef9a3f7U, 0xc67178f2U};

        struct Sha256State
        {
            std::array<std::uint32_t, 8> words{kSha256InitialState};
            std::array<std::uint8_t, 64> buffer{};
            std::size_t buffer_size{0};
            std::uint64_t total_bytes{0};
        };

        [[nodiscard]] std::uint32_t RotateRight(const std::uint32_t value,
                                                const std::uint32_t bits)
        {
            return (value >> bits) | (value << (32U - bits));
        }

        [[nodiscard]] std::uint32_t LoadBigEndianWord(const std::uint8_t *bytes)
        {
            return (static_cast<std::uint32_t>(bytes[0]) << 24U) |
                   (static_cast<std::uint32_t>(bytes[1]) << 16U) |
                   (static_cast<std::uint32_t>(bytes[2]) << 8U) |
                   static_cast<std::uint32_t>(bytes[3]);
        }

        void StoreBigEndianWord(const std::uint32_t value, std::uint8_t *out_bytes)
        {
            out_bytes[0] = static_cast<std::uint8_t>(value >> 24U);
            out_bytes[1] = static_cast<std::uint8_t>(value >> 16U);
            out_bytes[2] = static_cast<std::uint8_t>(value >> 8U);
            out_bytes[3] = static_cast<std::uint8_t>(value);
        }

        void ProcessSha256Block(Sha256State *state, const std::uint8_t *block)
        {
            std::array<std::uint32_t, 64> schedule{};
            for (std::size_t index = 0; index < 16; ++index)
            {
                schedule[index] = LoadBigEndianWord(block + index * 4U);
            }

            for (std::size_t index = 16; index < schedule.size(); ++index)
            {
                const std::uint32_t s0 =
                    RotateRight(schedule[index - 15U], 7U) ^
                    RotateRight(schedule[index - 15U], 18U) ^
                    (schedule[index - 15U] >> 3U);
                const std::uint32_t s1 =
                    RotateRight(schedule[index - 2U], 17U) ^
                    RotateRight(schedule[index - 2U], 19U) ^
                    (schedule[index - 2U] >> 10U);
                schedule[index] = schedule[index - 16U] + s0 +
                                  schedule[index - 7U] + s1;
            }

            std::uint32_t a = state->words[0];
            std::uint32_t b = state->words[1];
            std::uint32_t c = state->words[2];
            std::uint32_t d = state->words[3];
            std::uint32_t e = state->words[4];
            std::uint32_t f = state->words[5];
            std::uint32_t g = state->words[6];
            std::uint32_t h = state->words[7];

            for (std::size_t index = 0; index < schedule.size(); ++index)
            {
                const std::uint32_t sigma1 =
                    RotateRight(e, 6U) ^ RotateRight(e, 11U) ^ RotateRight(e, 25U);
                const std::uint32_t choice = (e & f) ^ (~e & g);
                const std::uint32_t temp1 =
                    h + sigma1 + choice + kSha256RoundConstants[index] + schedule[index];
                const std::uint32_t sigma0 =
                    RotateRight(a, 2U) ^ RotateRight(a, 13U) ^ RotateRight(a, 22U);
                const std::uint32_t majority = (a & b) ^ (a & c) ^ (b & c);
                const std::uint32_t temp2 = sigma0 + majority;

                h = g;
                g = f;
                f = e;
                e = d + temp1;
                d = c;
                c = b;
                b = a;
                a = temp1 + temp2;
            }

            state->words[0] += a;
            state->words[1] += b;
            state->words[2] += c;
            state->words[3] += d;
            state->words[4] += e;
            state->words[5] += f;
            state->words[6] += g;
            state->words[7] += h;
        }

        void UpdateSha256(Sha256State *state,
                          const std::uint8_t *data,
                          const std::size_t size)
        {
            if (size == 0)
            {
                return;
            }

            state->total_bytes += size;

            std::size_t offset = 0;
            while (offset < size)
            {
                const std::size_t remaining = size - offset;
                const std::size_t copy_size =
                    std::min<std::size_t>(remaining, state->buffer.size() - state->buffer_size);
                std::copy_n(data + offset,
                            copy_size,
                            state->buffer.begin() +
                                static_cast<std::ptrdiff_t>(state->buffer_size));
                state->buffer_size += copy_size;
                offset += copy_size;

                if (state->buffer_size == state->buffer.size())
                {
                    ProcessSha256Block(state, state->buffer.data());
                    state->buffer_size = 0;
                }
            }
        }

        [[nodiscard]] std::array<std::uint8_t, kSha256DigestBytes> FinalizeSha256(
            Sha256State state)
        {
            const std::uint64_t total_bits = state.total_bytes * 8U;

            state.buffer[state.buffer_size++] = 0x80U;
            if (state.buffer_size > 56U)
            {
                std::fill(state.buffer.begin() +
                              static_cast<std::ptrdiff_t>(state.buffer_size),
                          state.buffer.end(),
                          static_cast<std::uint8_t>(0));
                ProcessSha256Block(&state, state.buffer.data());
                state.buffer_size = 0;
            }

            std::fill(state.buffer.begin() +
                          static_cast<std::ptrdiff_t>(state.buffer_size),
                      state.buffer.begin() + 56,
                      static_cast<std::uint8_t>(0));

            for (std::size_t index = 0; index < 8U; ++index)
            {
                state.buffer[63U - index] =
                    static_cast<std::uint8_t>(total_bits >> (index * 8U));
            }
            ProcessSha256Block(&state, state.buffer.data());

            std::array<std::uint8_t, kSha256DigestBytes> digest{};
            for (std::size_t index = 0; index < state.words.size(); ++index)
            {
                StoreBigEndianWord(state.words[index], digest.data() + index * 4U);
            }
            return digest;
        }

        [[nodiscard]] std::string EncodeLowerHex(const std::uint8_t *bytes,
                                                 const std::size_t size)
        {
            static constexpr char kHexDigits[] = "0123456789abcdef";

            std::string encoded(size * 2U, '\0');
            for (std::size_t index = 0; index < size; ++index)
            {
                encoded[index * 2U] = kHexDigits[(bytes[index] >> 4U) & 0x0fU];
                encoded[index * 2U + 1U] = kHexDigits[bytes[index] & 0x0fU];
            }
            return encoded;
        }

        [[nodiscard]] TransferObjectChecksumFacts MakeObjectChecksumFacts(
            const ChunkChecksum &checksum,
            const std::uint64_t size)
        {
            TransferObjectChecksumFacts facts;
            facts.size = size;
            facts.checksum = checksum;
            facts.etag = checksum.value;
            return facts;
        }

        class IncrementalTransferChecksumState final : public TransferChecksumState
        {
        public:
            TransferChecksumUpdateResult Append(
                const TransferChecksumUpdateRequest &request) override
            {
                TransferChecksumUpdateResult result;
                if (finalized_)
                {
                    result.status = ObjectTransferStatusCode::kConflict;
                    result.error_detail =
                        "checksum state is finalized and must be reset before append";
                    return result;
                }

                ChunkChecksum chunk_checksum;
                std::string error_detail;
                const auto compute_status =
                    ComputeChunkChecksum(request.payload, &chunk_checksum, &error_detail);
                if (compute_status != StorageNodeStatusCode::kOk)
                {
                    result.status = ObjectTransferStatusCode::kInternalError;
                    result.error_detail = "failed to compute chunk checksum: " +
                                          error_detail;
                    return result;
                }

                if (request.expected_chunk_checksum.has_value())
                {
                    const auto verify_status = VerifyChunkChecksum(
                        request.payload,
                        *request.expected_chunk_checksum,
                        &chunk_checksum,
                        &error_detail);
                    if (verify_status != StorageNodeStatusCode::kOk)
                    {
                        result.status = verify_status == StorageNodeStatusCode::kChecksumMismatch
                                            ? ObjectTransferStatusCode::kChecksumMismatch
                                            : ObjectTransferStatusCode::kInternalError;
                        result.error_detail = "chunk checksum verification failed: " +
                                              error_detail;
                        return result;
                    }
                    result.chunk_checksum_verified = true;
                }

                const auto *bytes =
                    reinterpret_cast<const std::uint8_t *>(request.payload.data());
                UpdateSha256(&object_checksum_state_, bytes, request.payload.size());
                bytes_processed_ += static_cast<std::uint64_t>(request.payload.size());
                ++chunks_processed_;

                result.chunk_checksum = std::move(chunk_checksum);
                result.bytes_processed = bytes_processed_;
                result.chunks_processed = chunks_processed_;
                return result;
            }

            TransferChecksumFinalizeResult Finalize() override
            {
                TransferChecksumFinalizeResult result;
                if (finalized_)
                {
                    if (final_object_checksum_.has_value())
                    {
                        result.object_checksum = *final_object_checksum_;
                    }
                    return result;
                }

                finalized_ = true;
                const auto digest = FinalizeSha256(object_checksum_state_);
                ChunkChecksum checksum;
                checksum.algorithm = ChunkChecksumAlgorithm::kSha256;
                checksum.value = EncodeLowerHex(digest.data(), digest.size());
                checksum.size_bytes = bytes_processed_;
                checksum.computed_at = 0;

                final_object_checksum_ =
                    MakeObjectChecksumFacts(checksum, bytes_processed_);
                result.object_checksum = *final_object_checksum_;
                return result;
            }

            TransferChecksumSnapshot Snapshot() const override
            {
                TransferChecksumSnapshot snapshot;
                snapshot.bytes_processed = bytes_processed_;
                snapshot.chunks_processed = chunks_processed_;
                snapshot.finalized = finalized_;
                snapshot.object_checksum = final_object_checksum_;
                return snapshot;
            }

            void Reset() override
            {
                object_checksum_state_ = Sha256State{};
                bytes_processed_ = 0;
                chunks_processed_ = 0;
                finalized_ = false;
                final_object_checksum_.reset();
            }

        private:
            Sha256State object_checksum_state_{};
            std::uint64_t bytes_processed_{0};
            std::uint32_t chunks_processed_{0};
            bool finalized_{false};
            std::optional<TransferObjectChecksumFacts> final_object_checksum_;
        };
    } // namespace

    TransferChecksumState::~TransferChecksumState() = default;

    std::unique_ptr<TransferChecksumState> CreateTransferChecksumState()
    {
        return std::make_unique<IncrementalTransferChecksumState>();
    }

} // namespace storedemo
