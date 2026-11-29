/* Dual-issue SHA-256: SHA256H of stream A is overlapped with stream B.
 * These NEON crypto intrinsics assemble to sha256h / sha256h2 / su0 / su1.
 */

#include <arm_neon.h>
#include <stdint.h>
#include <string.h>

extern const uint32_t PJK_SHA256_K[];
extern const uint32_t PJK_SHA256_IV[8];
void hash_n(const uint8_t *data, size_t len, int n, uint8_t out[32]);

#define K PJK_SHA256_K
#define IV PJK_SHA256_IV

#define REV32(p) \
    vreinterpretq_u32_u8(vrev32q_u8(vreinterpretq_u8_u32( \
        vld1q_u32((const uint32_t *)(p)))))

static void sha256_process_arm_x2(
    uint32_t sa[8], uint32_t sb[8], const uint8_t *da, const uint8_t *db
) {
    uint32x4_t A0, A1, B0, B1, As0, As1, Bs0, Bs1;
    uint32x4_t MA0, MA1, MA2, MA3, MB0, MB1, MB2, MB3;
    uint32x4_t TA0, TA1, TA2, TB0, TB1, TB2;

    A0 = vld1q_u32(&sa[0]);
    A1 = vld1q_u32(&sa[4]);
    B0 = vld1q_u32(&sb[0]);
    B1 = vld1q_u32(&sb[4]);
    As0 = A0;
    As1 = A1;
    Bs0 = B0;
    Bs1 = B1;

    MA0 = REV32(da + 0);
    MA1 = REV32(da + 16);
    MA2 = REV32(da + 32);
    MA3 = REV32(da + 48);
    MB0 = REV32(db + 0);
    MB1 = REV32(db + 16);
    MB2 = REV32(db + 32);
    MB3 = REV32(db + 48);

    TA0 = vaddq_u32(MA0, vld1q_u32(&K[0x00]));
    TB0 = vaddq_u32(MB0, vld1q_u32(&K[0x00]));
    MA0 = vsha256su0q_u32(MA0, MA1);
    MB0 = vsha256su0q_u32(MB0, MB1);
    TA2 = A0;
    TB2 = B0;
    TA1 = vaddq_u32(MA1, vld1q_u32(&K[0x04]));
    TB1 = vaddq_u32(MB1, vld1q_u32(&K[0x04]));
    A0 = vsha256hq_u32(A0, A1, TA0);
    B0 = vsha256hq_u32(B0, B1, TB0);
    A1 = vsha256h2q_u32(A1, TA2, TA0);
    B1 = vsha256h2q_u32(B1, TB2, TB0);
    MA0 = vsha256su1q_u32(MA0, MA2, MA3);
    MB0 = vsha256su1q_u32(MB0, MB2, MB3);

    MA1 = vsha256su0q_u32(MA1, MA2);
    MB1 = vsha256su0q_u32(MB1, MB2);
    TA2 = A0;
    TB2 = B0;
    TA0 = vaddq_u32(MA2, vld1q_u32(&K[0x08]));
    TB0 = vaddq_u32(MB2, vld1q_u32(&K[0x08]));
    A0 = vsha256hq_u32(A0, A1, TA1);
    B0 = vsha256hq_u32(B0, B1, TB1);
    A1 = vsha256h2q_u32(A1, TA2, TA1);
    B1 = vsha256h2q_u32(B1, TB2, TB1);
    MA1 = vsha256su1q_u32(MA1, MA3, MA0);
    MB1 = vsha256su1q_u32(MB1, MB3, MB0);

    MA2 = vsha256su0q_u32(MA2, MA3);
    MB2 = vsha256su0q_u32(MB2, MB3);
    TA2 = A0;
    TB2 = B0;
    TA1 = vaddq_u32(MA3, vld1q_u32(&K[0x0c]));
    TB1 = vaddq_u32(MB3, vld1q_u32(&K[0x0c]));
    A0 = vsha256hq_u32(A0, A1, TA0);
    B0 = vsha256hq_u32(B0, B1, TB0);
    A1 = vsha256h2q_u32(A1, TA2, TA0);
    B1 = vsha256h2q_u32(B1, TB2, TB0);
    MA2 = vsha256su1q_u32(MA2, MA0, MA1);
    MB2 = vsha256su1q_u32(MB2, MB0, MB1);

    MA3 = vsha256su0q_u32(MA3, MA0);
    MB3 = vsha256su0q_u32(MB3, MB0);
    TA2 = A0;
    TB2 = B0;
    TA0 = vaddq_u32(MA0, vld1q_u32(&K[0x10]));
    TB0 = vaddq_u32(MB0, vld1q_u32(&K[0x10]));
    A0 = vsha256hq_u32(A0, A1, TA1);
    B0 = vsha256hq_u32(B0, B1, TB1);
    A1 = vsha256h2q_u32(A1, TA2, TA1);
    B1 = vsha256h2q_u32(B1, TB2, TB1);
    MA3 = vsha256su1q_u32(MA3, MA1, MA2);
    MB3 = vsha256su1q_u32(MB3, MB1, MB2);

    MA0 = vsha256su0q_u32(MA0, MA1);
    MB0 = vsha256su0q_u32(MB0, MB1);
    TA2 = A0;
    TB2 = B0;
    TA1 = vaddq_u32(MA1, vld1q_u32(&K[0x14]));
    TB1 = vaddq_u32(MB1, vld1q_u32(&K[0x14]));
    A0 = vsha256hq_u32(A0, A1, TA0);
    B0 = vsha256hq_u32(B0, B1, TB0);
    A1 = vsha256h2q_u32(A1, TA2, TA0);
    B1 = vsha256h2q_u32(B1, TB2, TB0);
    MA0 = vsha256su1q_u32(MA0, MA2, MA3);
    MB0 = vsha256su1q_u32(MB0, MB2, MB3);

    MA1 = vsha256su0q_u32(MA1, MA2);
    MB1 = vsha256su0q_u32(MB1, MB2);
    TA2 = A0;
    TB2 = B0;
    TA0 = vaddq_u32(MA2, vld1q_u32(&K[0x18]));
    TB0 = vaddq_u32(MB2, vld1q_u32(&K[0x18]));
    A0 = vsha256hq_u32(A0, A1, TA1);
    B0 = vsha256hq_u32(B0, B1, TB1);
    A1 = vsha256h2q_u32(A1, TA2, TA1);
    B1 = vsha256h2q_u32(B1, TB2, TB1);
    MA1 = vsha256su1q_u32(MA1, MA3, MA0);
    MB1 = vsha256su1q_u32(MB1, MB3, MB0);

    MA2 = vsha256su0q_u32(MA2, MA3);
    MB2 = vsha256su0q_u32(MB2, MB3);
    TA2 = A0;
    TB2 = B0;
    TA1 = vaddq_u32(MA3, vld1q_u32(&K[0x1c]));
    TB1 = vaddq_u32(MB3, vld1q_u32(&K[0x1c]));
    A0 = vsha256hq_u32(A0, A1, TA0);
    B0 = vsha256hq_u32(B0, B1, TB0);
    A1 = vsha256h2q_u32(A1, TA2, TA0);
    B1 = vsha256h2q_u32(B1, TB2, TB0);
    MA2 = vsha256su1q_u32(MA2, MA0, MA1);
    MB2 = vsha256su1q_u32(MB2, MB0, MB1);

    MA3 = vsha256su0q_u32(MA3, MA0);
    MB3 = vsha256su0q_u32(MB3, MB0);
    TA2 = A0;
    TB2 = B0;
    TA0 = vaddq_u32(MA0, vld1q_u32(&K[0x20]));
    TB0 = vaddq_u32(MB0, vld1q_u32(&K[0x20]));
    A0 = vsha256hq_u32(A0, A1, TA1);
    B0 = vsha256hq_u32(B0, B1, TB1);
    A1 = vsha256h2q_u32(A1, TA2, TA1);
    B1 = vsha256h2q_u32(B1, TB2, TB1);
    MA3 = vsha256su1q_u32(MA3, MA1, MA2);
    MB3 = vsha256su1q_u32(MB3, MB1, MB2);

    MA0 = vsha256su0q_u32(MA0, MA1);
    MB0 = vsha256su0q_u32(MB0, MB1);
    TA2 = A0;
    TB2 = B0;
    TA1 = vaddq_u32(MA1, vld1q_u32(&K[0x24]));
    TB1 = vaddq_u32(MB1, vld1q_u32(&K[0x24]));
    A0 = vsha256hq_u32(A0, A1, TA0);
    B0 = vsha256hq_u32(B0, B1, TB0);
    A1 = vsha256h2q_u32(A1, TA2, TA0);
    B1 = vsha256h2q_u32(B1, TB2, TB0);
    MA0 = vsha256su1q_u32(MA0, MA2, MA3);
    MB0 = vsha256su1q_u32(MB0, MB2, MB3);

    MA1 = vsha256su0q_u32(MA1, MA2);
    MB1 = vsha256su0q_u32(MB1, MB2);
    TA2 = A0;
    TB2 = B0;
    TA0 = vaddq_u32(MA2, vld1q_u32(&K[0x28]));
    TB0 = vaddq_u32(MB2, vld1q_u32(&K[0x28]));
    A0 = vsha256hq_u32(A0, A1, TA1);
    B0 = vsha256hq_u32(B0, B1, TB1);
    A1 = vsha256h2q_u32(A1, TA2, TA1);
    B1 = vsha256h2q_u32(B1, TB2, TB1);
    MA1 = vsha256su1q_u32(MA1, MA3, MA0);
    MB1 = vsha256su1q_u32(MB1, MB3, MB0);

    MA2 = vsha256su0q_u32(MA2, MA3);
    MB2 = vsha256su0q_u32(MB2, MB3);
    TA2 = A0;
    TB2 = B0;
    TA1 = vaddq_u32(MA3, vld1q_u32(&K[0x2c]));
    TB1 = vaddq_u32(MB3, vld1q_u32(&K[0x2c]));
    A0 = vsha256hq_u32(A0, A1, TA0);
    B0 = vsha256hq_u32(B0, B1, TB0);
    A1 = vsha256h2q_u32(A1, TA2, TA0);
    B1 = vsha256h2q_u32(B1, TB2, TB0);
    MA2 = vsha256su1q_u32(MA2, MA0, MA1);
    MB2 = vsha256su1q_u32(MB2, MB0, MB1);

    MA3 = vsha256su0q_u32(MA3, MA0);
    MB3 = vsha256su0q_u32(MB3, MB0);
    TA2 = A0;
    TB2 = B0;
    TA0 = vaddq_u32(MA0, vld1q_u32(&K[0x30]));
    TB0 = vaddq_u32(MB0, vld1q_u32(&K[0x30]));
    A0 = vsha256hq_u32(A0, A1, TA1);
    B0 = vsha256hq_u32(B0, B1, TB1);
    A1 = vsha256h2q_u32(A1, TA2, TA1);
    B1 = vsha256h2q_u32(B1, TB2, TB1);
    MA3 = vsha256su1q_u32(MA3, MA1, MA2);
    MB3 = vsha256su1q_u32(MB3, MB1, MB2);

    TA2 = A0;
    TB2 = B0;
    TA1 = vaddq_u32(MA1, vld1q_u32(&K[0x34]));
    TB1 = vaddq_u32(MB1, vld1q_u32(&K[0x34]));
    A0 = vsha256hq_u32(A0, A1, TA0);
    B0 = vsha256hq_u32(B0, B1, TB0);
    A1 = vsha256h2q_u32(A1, TA2, TA0);
    B1 = vsha256h2q_u32(B1, TB2, TB0);

    TA2 = A0;
    TB2 = B0;
    TA0 = vaddq_u32(MA2, vld1q_u32(&K[0x38]));
    TB0 = vaddq_u32(MB2, vld1q_u32(&K[0x38]));
    A0 = vsha256hq_u32(A0, A1, TA1);
    B0 = vsha256hq_u32(B0, B1, TB1);
    A1 = vsha256h2q_u32(A1, TA2, TA1);
    B1 = vsha256h2q_u32(B1, TB2, TB1);

    TA2 = A0;
    TB2 = B0;
    TA1 = vaddq_u32(MA3, vld1q_u32(&K[0x3c]));
    TB1 = vaddq_u32(MB3, vld1q_u32(&K[0x3c]));
    A0 = vsha256hq_u32(A0, A1, TA0);
    B0 = vsha256hq_u32(B0, B1, TB0);
    A1 = vsha256h2q_u32(A1, TA2, TA0);
    B1 = vsha256h2q_u32(B1, TB2, TB0);

    TA2 = A0;
    TB2 = B0;
    A0 = vsha256hq_u32(A0, A1, TA1);
    B0 = vsha256hq_u32(B0, B1, TB1);
    A1 = vsha256h2q_u32(A1, TA2, TA1);
    B1 = vsha256h2q_u32(B1, TB2, TB1);

    A0 = vaddq_u32(A0, As0);
    A1 = vaddq_u32(A1, As1);
    B0 = vaddq_u32(B0, Bs0);
    B1 = vaddq_u32(B1, Bs1);

    vst1q_u32(&sa[0], A0);
    vst1q_u32(&sa[4], A1);
    vst1q_u32(&sb[0], B0);
    vst1q_u32(&sb[4], B1);
}

static void pad_short(uint8_t block[64], const uint8_t *data, size_t len) {
    uint64_t bits = (uint64_t)len * 8;
    memset(block, 0, 64);
    if (len) {
        memcpy(block, data, len);
    }
    block[len] = 0x80;
    block[63] = (uint8_t)bits;
    block[62] = (uint8_t)(bits >> 8);
    block[61] = (uint8_t)(bits >> 16);
    block[60] = (uint8_t)(bits >> 24);
    block[59] = (uint8_t)(bits >> 32);
    block[58] = (uint8_t)(bits >> 40);
    block[57] = (uint8_t)(bits >> 48);
    block[56] = (uint8_t)(bits >> 56);
}

static void state_to_padded32(const uint32_t st[8], uint8_t block[64]) {
    memset(block, 0, 64);
    for (int i = 0; i < 8; i++) {
        block[i * 4 + 0] = (uint8_t)(st[i] >> 24);
        block[i * 4 + 1] = (uint8_t)(st[i] >> 16);
        block[i * 4 + 2] = (uint8_t)(st[i] >> 8);
        block[i * 4 + 3] = (uint8_t)(st[i]);
    }
    block[32] = 0x80;
    block[62] = 0x01;
}

static void store_be_state(const uint32_t st[8], uint8_t out[32]) {
    for (int i = 0; i < 8; i++) {
        out[i * 4 + 0] = (uint8_t)(st[i] >> 24);
        out[i * 4 + 1] = (uint8_t)(st[i] >> 16);
        out[i * 4 + 2] = (uint8_t)(st[i] >> 8);
        out[i * 4 + 3] = (uint8_t)(st[i]);
    }
}

void hash_n_repeat(
    const uint8_t *data, size_t len, int jobs, int iterations, uint8_t out[32]
) {
    uint8_t first[64], ba[64], bb[64], last[32];
    uint32_t sa[8], sb[8];
    int j;

    if (jobs <= 0 || iterations <= 0) {
        if (out) {
            memset(out, 0, 32);
        }
        return;
    }
    if (len >= 56) {
        for (j = 0; j < jobs; j++) {
            hash_n(data, len, iterations, last);
        }
        if (out) {
            memcpy(out, last, 32);
        }
        return;
    }

    pad_short(first, data, len);
    for (j = 0; j + 1 < jobs; j += 2) {
        memcpy(sa, IV, sizeof(sa));
        memcpy(sb, IV, sizeof(sb));
        sha256_process_arm_x2(sa, sb, first, first);
        for (int i = 1; i < iterations; i++) {
            state_to_padded32(sa, ba);
            state_to_padded32(sb, bb);
            memcpy(sa, IV, sizeof(sa));
            memcpy(sb, IV, sizeof(sb));
            sha256_process_arm_x2(sa, sb, ba, bb);
        }
        store_be_state(sb, last);
    }
    if (j < jobs) {
        hash_n(data, len, iterations, last);
    }
    if (out) {
        memcpy(out, last, 32);
    }
}
