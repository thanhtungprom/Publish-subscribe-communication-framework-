#include "protocol.h"
#include "buffer.h"
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <assert.h>

static void test_framing_coalesce_and_fragment(void) {
    printf("[TEST] Running TCP Stream Framing & Fragmentation Test...\n");

    const char *topics[] = {"news/sports", "iot/temp", "finance/stock"};
    const char *payloads[] = {
        "Goal scored in 90th minute!",
        "28.5C Humidity: 65%",
        "AAPL up 2.4%, GOOG up 3.1%"
    };
    int num_frames = 3;

    /* Build contiguous stream of 3 frames */
    byte_buffer_t *stream = buffer_create(1024);
    assert(stream != NULL);

    for (int i = 0; i < num_frames; i++) {
        uint16_t t_len = (uint16_t)strlen(topics[i]);
        uint32_t p_len = (uint32_t)strlen(payloads[i]);

        frame_header_t hdr;
        frame_header_init(&hdr, MSG_PUBLISH, t_len, STATUS_OK, p_len);

        frame_header_t wire_hdr;
        frame_header_to_network(&hdr, &wire_hdr);

        assert(buffer_append(stream, &wire_hdr, sizeof(wire_hdr)));
        assert(buffer_append(stream, topics[i], t_len));
        assert(buffer_append(stream, payloads[i], p_len));
    }

    size_t total_stream_bytes = buffer_readable_bytes(stream);
    printf("  Serialized %d frames into single continuous stream (%zu bytes)\n", num_frames, total_stream_bytes);

    /* Now simulate receiving stream in arbitrary small fragments (e.g., 5 bytes at a time) */
    byte_buffer_t *rx_buf = buffer_create(128);
    assert(rx_buf != NULL);

    const uint8_t *raw_stream = buffer_read_ptr(stream);
    size_t offset = 0;
    size_t chunk_size = 5; /* 5 bytes per simulated TCP segment */
    int frames_decoded = 0;

    while (offset < total_stream_bytes) {
        size_t to_feed = (offset + chunk_size <= total_stream_bytes) ? chunk_size : (total_stream_bytes - offset);
        assert(buffer_append(rx_buf, raw_stream + offset, to_feed));
        offset += to_feed;

        /* Attempt frame parsing on accumulated buffer */
        while (buffer_readable_bytes(rx_buf) >= sizeof(frame_header_t)) {
            const uint8_t *ptr = buffer_read_ptr(rx_buf);
            frame_header_t wire_hdr;
            memcpy(&wire_hdr, ptr, sizeof(frame_header_t));

            frame_header_t host_hdr;
            frame_header_to_host(&wire_hdr, &host_hdr);

            assert(frame_header_validate(&host_hdr));

            size_t expected_frame_sz = sizeof(frame_header_t) + host_hdr.topic_len + host_hdr.payload_len;
            if (buffer_readable_bytes(rx_buf) < expected_frame_sz) {
                /* Fragmented packet: wait for more bytes */
                break;
            }

            /* Successfully assembled a complete frame! */
            char dec_topic[MAX_TOPIC_LEN + 1] = {0};
            memcpy(dec_topic, ptr + sizeof(frame_header_t), host_hdr.topic_len);

            char dec_payload[512] = {0};
            memcpy(dec_payload, ptr + sizeof(frame_header_t) + host_hdr.topic_len, host_hdr.payload_len);

            printf("  -> [Decoded Frame #%d] Type: %s, Topic: '%s', Payload: '%s'\n",
                   frames_decoded + 1, msg_type_to_str((msg_type_t)host_hdr.msg_type), dec_topic, dec_payload);

            assert(strcmp(dec_topic, topics[frames_decoded]) == 0);
            assert(strcmp(dec_payload, payloads[frames_decoded]) == 0);

            buffer_consume(rx_buf, expected_frame_sz);
            frames_decoded++;
        }
    }

    assert(frames_decoded == num_frames);
    assert(buffer_readable_bytes(rx_buf) == 0);

    buffer_free(rx_buf);
    buffer_free(stream);

    printf("[SUCCESS] All %d fragmented & coalesced frames parsed with 100%% byte fidelity!\n", num_frames);
}

int main(void) {
    test_framing_coalesce_and_fragment();
    return 0;
}
