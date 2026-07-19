//===----------------------------------------------------------------------===//
//
//                         BusTub
//
// clock_replacer.cpp
//
// Identification: src/buffer/clock_replacer.cpp
//
// Copyright (c) 2015-2025, Carnegie Mellon University Database Group
//
//===----------------------------------------------------------------------===//

#include "buffer/clock_replacer.h"

using namespace std;

namespace bustub {

/**
 * Create a new ClockReplacer.
 * @param num_pages the maximum number of pages the ClockReplacer will be required to store
 */
ClockReplacer::ClockReplacer(size_t num_pages) {}

/**
 * Destroys the ClockReplacer.
 */
ClockReplacer::~ClockReplacer() = default;

auto ClockReplacer::Victim(frame_id_t *frame_id) -> bool { return false; }

    int victim_id = candidates->front();
    candidates->pop_front();
    *frame_id = victim_id;
    candidate_attendance->at(victim_id) = 0;
    return true;
}

void ClockReplacer::Pin(frame_id_t frame_id) {
    if (candidate_attendance->at(frame_id) == 1) {
            candidates->remove(frame_id);
            candidate_attendance->at(frame_id) = 0;
    }
}

auto ClockReplacer::Size() -> size_t { return 0; }

}  // namespace bustub
