/**
 * @file proto.h
 * @brief Wire protocol of the kv_cache app (shared by server and client).
 *
 * Request  = KvReqHdr, followed by value_size bytes for a PUT.
 *   hdr.w  : same encoding as a trace word, bit 63 = op (0 GET, 1 PUT), bits 0-62 = key
 *   hdr.num_records, hdr.value_size : the client's table geometry; the server
 *            compares them with its own table and answers with a 1-byte error
 *            response on mismatch, so a config mismatch fails loudly.
 * Response = GET: value_size bytes (first 8 bytes == key)
 *            PUT: 8 bytes (== key)
 *            error: 1 byte
 */
#pragma once

#include <cstdint>

struct KvReqHdr {
  uint64_t w;
  uint64_t num_records;
  uint64_t value_size;
};
static_assert(sizeof(KvReqHdr) == 24, "KvReqHdr must be 24 bytes");

static constexpr size_t kKvPutAckSize = 8;
static constexpr size_t kKvErrRespSize = 1;
