/* SPSC/MPMC job ring: packed (id, kind, payload pointer) in shared memory.
 *
 * Layout: [header][JobSlot cap][arena]
 * Produce/claim are atomic index bumps; slots are written before head
 * is published. Payload bytes live in the arena; intern once, reuse.
 */

#include <stdalign.h>
#include <stdatomic.h>
#include <stddef.h>
#include <stdint.h>
#include <string.h>

#define PJK_RING_MAGIC 0x504A4B52u /* 'PJKR' */

typedef struct {
    uint64_t id;
    uint32_t kind;
    uint32_t payload_off;
    uint32_t payload_len;
    uint32_t pad;
} JobSlot;

typedef struct {
    uint32_t magic;
    uint32_t cap;
    uint32_t cap_mask;
    uint32_t slot_off;
    uint32_t arena_off;
    uint32_t arena_cap;
    uint32_t pad;
    uint32_t _pad1;
    alignas(64) atomic_uint_fast64_t head;
    alignas(64) atomic_uint_fast64_t tail;
    alignas(64) atomic_uint_fast64_t next_id;
    alignas(64) atomic_uint_fast32_t arena_used;
} JobRingHdr;

static JobRingHdr *hdr(void *mem) { return (JobRingHdr *)mem; }

static JobSlot *slots(void *mem) {
    JobRingHdr *h = hdr(mem);
    return (JobSlot *)((uint8_t *)mem + h->slot_off);
}

static uint8_t *arena(void *mem) {
    JobRingHdr *h = hdr(mem);
    return (uint8_t *)mem + h->arena_off;
}

size_t job_ring_footprint(uint32_t cap, uint32_t arena_cap) {
    if (cap == 0 || (cap & (cap - 1u)) != 0) {
        return 0;
    }
    size_t slot_bytes = (size_t)cap * sizeof(JobSlot);
    size_t off = sizeof(JobRingHdr);
    off = (off + 63u) & ~(size_t)63;
    return off + slot_bytes + arena_cap;
}

int job_ring_init(void *mem, size_t mem_size, uint32_t cap, uint32_t arena_cap) {
    size_t need = job_ring_footprint(cap, arena_cap);
    if (mem == NULL || need == 0 || mem_size < need) {
        return -1;
    }
    memset(mem, 0, need);
    JobRingHdr *h = hdr(mem);
    size_t off = sizeof(JobRingHdr);
    off = (off + 63u) & ~(size_t)63;
    h->magic = PJK_RING_MAGIC;
    h->cap = cap;
    h->cap_mask = cap - 1u;
    h->slot_off = (uint32_t)off;
    h->arena_off = (uint32_t)(off + (size_t)cap * sizeof(JobSlot));
    h->arena_cap = arena_cap;
    atomic_store(&h->head, 0);
    atomic_store(&h->tail, 0);
    atomic_store(&h->next_id, 1);
    atomic_store(&h->arena_used, 0);
    return 0;
}

int32_t job_ring_intern(void *mem, const uint8_t *data, uint32_t len) {
    JobRingHdr *h = hdr(mem);
    if (h->magic != PJK_RING_MAGIC) {
        return -1;
    }
    uint8_t *a = arena(mem);
    uint32_t used = atomic_load(&h->arena_used);
    for (uint32_t off = 0; off + 4 <= used;) {
        uint32_t slen;
        memcpy(&slen, a + off, 4);
        if (slen == len && off + 4 + len <= used &&
            memcmp(a + off + 4, data, len) == 0) {
            return (int32_t)off;
        }
        off += 4 + slen;
        off = (off + 3u) & ~3u;
    }
    uint32_t need = 4 + len;
    need = (need + 3u) & ~3u;
    if ((uint64_t)used + need > h->arena_cap) {
        return -1;
    }
    memcpy(a + used, &len, 4);
    if (len) {
        memcpy(a + used + 4, data, len);
    }
    atomic_store(&h->arena_used, used + need);
    return (int32_t)used;
}

uint32_t job_ring_produce_n(
    void *mem, uint32_t kind, uint32_t payload_off, uint32_t payload_len, uint32_t n
) {
    /* Single producer: write slots, then publish head. */
    JobRingHdr *h = hdr(mem);
    if (h->magic != PJK_RING_MAGIC || n == 0) {
        return 0;
    }
    uint32_t cap = h->cap;
    uint32_t mask = h->cap_mask;
    JobSlot *s = slots(mem);
    uint64_t head = atomic_load_explicit(&h->head, memory_order_relaxed);
    uint64_t tail = atomic_load_explicit(&h->tail, memory_order_acquire);
    uint64_t used = head - tail;
    if (used >= cap) {
        return 0;
    }
    uint32_t room = cap - (uint32_t)used;
    uint32_t k = n < room ? n : room;
    uint64_t base_id = atomic_fetch_add(&h->next_id, k);
    for (uint32_t i = 0; i < k; i++) {
        JobSlot *slot = &s[(head + i) & mask];
        slot->id = base_id + i;
        slot->kind = kind;
        slot->payload_off = payload_off;
        slot->payload_len = payload_len;
        slot->pad = 0;
    }
    atomic_store_explicit(&h->head, head + k, memory_order_release);
    return k;
}

uint32_t job_ring_claim(void *mem, uint32_t limit) {
    JobRingHdr *h = hdr(mem);
    if (h->magic != PJK_RING_MAGIC || limit == 0) {
        return 0;
    }
    for (;;) {
        uint64_t tail = atomic_load_explicit(&h->tail, memory_order_relaxed);
        uint64_t head = atomic_load_explicit(&h->head, memory_order_acquire);
        if (tail >= head) {
            return 0;
        }
        uint32_t avail = (uint32_t)(head - tail);
        uint32_t k = limit < avail ? limit : avail;
        if (atomic_compare_exchange_weak_explicit(
                &h->tail, &tail, tail + k, memory_order_acq_rel, memory_order_relaxed
            )) {
            return k;
        }
    }
}

uint32_t job_ring_claim_copy(void *mem, JobSlot *out, uint32_t limit) {
    JobRingHdr *h = hdr(mem);
    if (h->magic != PJK_RING_MAGIC || limit == 0 || out == NULL) {
        return 0;
    }
    uint32_t mask = h->cap_mask;
    JobSlot *s = slots(mem);
    for (;;) {
        uint64_t tail = atomic_load_explicit(&h->tail, memory_order_relaxed);
        uint64_t head = atomic_load_explicit(&h->head, memory_order_acquire);
        if (tail >= head) {
            return 0;
        }
        uint32_t avail = (uint32_t)(head - tail);
        uint32_t k = limit < avail ? limit : avail;
        if (atomic_compare_exchange_weak_explicit(
                &h->tail, &tail, tail + k, memory_order_acq_rel, memory_order_relaxed
            )) {
            for (uint32_t i = 0; i < k; i++) {
                out[i] = s[(tail + i) & mask];
            }
            return k;
        }
    }
}

uint64_t job_ring_qsize(void *mem) {
    JobRingHdr *h = hdr(mem);
    if (h->magic != PJK_RING_MAGIC) {
        return 0;
    }
    uint64_t head = atomic_load_explicit(&h->head, memory_order_acquire);
    uint64_t tail = atomic_load_explicit(&h->tail, memory_order_acquire);
    return head > tail ? head - tail : 0;
}

uint32_t job_ring_cap(void *mem) {
    JobRingHdr *h = hdr(mem);
    return h->magic == PJK_RING_MAGIC ? h->cap : 0;
}
