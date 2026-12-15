// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

#include "runtime/bufferpool/system-allocator.h"

#include <sys/mman.h>

#include "gutil/strings/substitute.h"
#include "kudu/util/logging.h"
#include "util/bit-util.h"
#include "util/error-util.h"
#include "util/malloc-util.h"

#include "common/names.h"

// TODO: IMPALA-5073: this should eventually become the default once we are confident
// that it is superior to allocating via TCMalloc.
DEFINE_bool(mmap_buffers, false,
    "(Experimental) If true, allocate buffers directly from the operating system "
    "instead of with TCMalloc.");

DEFINE_bool(madvise_huge_pages, true,
    "(Advanced) If true, advise operating system to back large memory buffers with huge "
    "pages. When using a malloc that is not compatible with huge pages, this will use "
    "mmap to get memory eligible for huge pages.");

namespace impala {

/// These are the page sizes on x86-64. We could parse /proc/meminfo to programmatically
/// get this, but it is unlikely to change unless we port to a different architecture.
static int64_t SMALL_PAGE_SIZE = 4LL * 1024;
static int64_t HUGE_PAGE_SIZE = 2LL * 1024 * 1024;

#ifdef MADV_HUGEPAGE
/// Calls madvise() with a huge page hint ('advice' is MADV_HUGEPAGE or MADV_NOHUGEPAGE).
/// These are only hints, so failures are logged and otherwise ignored. In particular,
/// this does not retry on EAGAIN. The kernel returns EAGAIN when it fails to split or
/// merge VMAs, which in practice means the process has reached vm.max_map_count. That
/// condition is not transient, so retrying would spin forever on the mmap lock
/// (IMPALA-15860).
static void MadviseHugePageHint(void* mem, int64_t len, int advice,
    const char* advice_name) {
  if (LIKELY(madvise(mem, len, advice) == 0)) return;
  int err = errno;
  DCHECK_EQ(err, EAGAIN) << "madvise(" << advice_name << ") shouldn't fail: "
                         << GetStrErrMsg(err);
  KLOG_EVERY_N_SECS(WARNING, 60) << "madvise(" << advice_name << ") failed, "
      << "continuing without it: " << GetStrErrMsg(err) << ". This may indicate that "
      << "the process is near the vm.max_map_count limit.";
}
#endif

SystemAllocator::SystemAllocator(int64_t min_buffer_len)
  : min_buffer_len_(min_buffer_len),
    malloc_huge_page_support_(MallocUtil::GetInstance()->GetHugePageSupport()){
  DCHECK(BitUtil::IsPowerOf2(min_buffer_len));
}

bool SystemAllocator::UsesMMapForHugePageAlloc(int64_t size) {
  //  The allocation is eligible for huge pages (multiple of huge page size)
  //  AND madvise_huge_pages=true
  //  AND the malloc implementation doesn't support huge pages.
  bool huge_page_sized = size % HUGE_PAGE_SIZE == 0;
  return huge_page_sized && FLAGS_madvise_huge_pages &&
    malloc_huge_page_support_ == MallocUtil::HugePageSupport::MADVISE_INCOMPATIBLE;
}

Status SystemAllocator::Allocate(int64_t len, BufferPool::BufferHandle* buffer,
    AtomicInt64* mmapped_bytes_counter) {
  DCHECK_GE(len, min_buffer_len_);
  DCHECK_LE(len, BufferPool::MAX_BUFFER_BYTES);
  DCHECK(BitUtil::IsPowerOf2(len)) << len;

  uint8_t* buffer_mem;
  // When malloc doesn't support huge pages, we fall back to mmap to get huge pages
  // for eligible allocations.
  if (FLAGS_mmap_buffers || UsesMMapForHugePageAlloc(len)) {
    RETURN_IF_ERROR(AllocateViaMMap(len, &buffer_mem));
    mmapped_bytes_counter->Add(len);
  } else {
    RETURN_IF_ERROR(AllocateViaMalloc(len, &buffer_mem));
  }
  buffer->Open(buffer_mem, len, CpuInfo::GetCurrentCore());
  return Status::OK();
}

Status SystemAllocator::AllocateViaMMap(int64_t len, uint8_t** buffer_mem) {
  int64_t map_len = len;
  bool use_huge_pages = len % HUGE_PAGE_SIZE == 0 && FLAGS_madvise_huge_pages;
  if (use_huge_pages) {
    // Map an extra huge page so we can fix up the alignment if needed.
    map_len += HUGE_PAGE_SIZE;
  }
  uint8_t* mem = reinterpret_cast<uint8_t*>(
      mmap(nullptr, map_len, PROT_READ | PROT_WRITE, MAP_ANONYMOUS | MAP_PRIVATE, -1, 0));
  if (mem == MAP_FAILED) {
    const char* error = strerror(errno);
    return Status(TErrorCode::BUFFER_ALLOCATION_FAILED, len, error);
  }

  if (use_huge_pages) {
    // mmap() may return memory that is not aligned to the huge page size. For the
    // subsequent madvise() call to work well, we need to align it ourselves and
    // unmap the memory on either side of the buffer that we don't need.
    uintptr_t misalignment = reinterpret_cast<uintptr_t>(mem) % HUGE_PAGE_SIZE;
    if (misalignment != 0) {
      uintptr_t fixup = HUGE_PAGE_SIZE - misalignment;
      munmap(mem, fixup);
      mem += fixup;
      map_len -= fixup;
    }
    munmap(mem + len, map_len - len);
    DCHECK_EQ(reinterpret_cast<uintptr_t>(mem) % HUGE_PAGE_SIZE, 0)
        << std::hex << reinterpret_cast<uintptr_t>(mem);
    // Mark the buffer as a candidate for promotion to huge pages. The Linux Transparent
    // Huge Pages implementation will try to back the memory with a huge page if it is
    // enabled. MADV_HUGEPAGE was introduced in 2.6.38, so we similarly need to skip this
    // code if we are compiling against an older kernel.
#ifdef MADV_HUGEPAGE
    MadviseHugePageHint(mem, len, MADV_HUGEPAGE, "MADV_HUGEPAGE");
#endif
  }
  *buffer_mem = mem;
  return Status::OK();
}

Status SystemAllocator::AllocateViaMalloc(int64_t len, uint8_t** buffer_mem) {
  DCHECK(!UsesMMapForHugePageAlloc(len));
  bool use_huge_pages = len % HUGE_PAGE_SIZE == 0 && FLAGS_madvise_huge_pages;
  // Allocate, aligned to the page size that we expect to back the memory range.
  // This ensures that it can be backed by a whole pages, rather than parts of pages.
  size_t alignment = use_huge_pages ? HUGE_PAGE_SIZE : SMALL_PAGE_SIZE;
  int rc = posix_memalign(reinterpret_cast<void**>(buffer_mem), alignment, len);
#ifdef THREAD_SANITIZER
  // Workaround TSAN bug where posix_memalign returns 0 even when allocation fails. It
  // should instead return ENOMEM. See https://reviews.llvm.org/D35690.
  if (rc == 0 && *buffer_mem == nullptr && len != 0) rc = ENOMEM;
#endif
  if (rc != 0) {
    return Status(TErrorCode::BUFFER_ALLOCATION_FAILED, len,
        Substitute("posix_memalign() failed to allocate buffer: $0", GetStrErrMsg()));
  }
  if (use_huge_pages &&
      malloc_huge_page_support_ == MallocUtil::HugePageSupport::MADVISE_COMPATIBLE) {
#ifdef MADV_HUGEPAGE
    MadviseHugePageHint(*buffer_mem, len, MADV_HUGEPAGE, "MADV_HUGEPAGE");
#endif
  }
  return Status::OK();
}

void SystemAllocator::Free(BufferPool::BufferHandle&& buffer,
    AtomicInt64* mmapped_bytes_counter) {
  // When malloc doesn't support huge pages, Allocate() uses mmap to get huge pages.
  // Detect whether we need to use munmap to free this buffer.
  bool mmapped_huge_page = UsesMMapForHugePageAlloc(buffer.len());
  if (FLAGS_mmap_buffers || mmapped_huge_page) {
    int rc = munmap(buffer.data(), buffer.len());
    DCHECK_EQ(rc, 0) << "Unexpected munmap() error: " << errno;
    mmapped_bytes_counter->Add(-buffer.len());
  } else {
    bool use_huge_pages = buffer.len() % HUGE_PAGE_SIZE == 0 && FLAGS_madvise_huge_pages;
    if (use_huge_pages &&
        malloc_huge_page_support_ != MallocUtil::HugePageSupport::MADVISE_UNNECESSARY) {
      DCHECK_NE(malloc_huge_page_support_,
          MallocUtil::HugePageSupport::MADVISE_INCOMPATIBLE);
      // Undo the madvise so that is isn't a candidate to be newly backed by huge pages.
      // We depend on TCMalloc's "aggressive decommit" mode decommitting the physical
      // huge pages with madvise(DONTNEED) when we call free(). Otherwise, this huge
      // page region may be divvied up and subsequently decommitted in smaller chunks,
      // which may not actually release the physical memory, causing Impala physical
      // memory usage to exceed the process limit.
#ifdef MADV_NOHUGEPAGE
      MadviseHugePageHint(buffer.data(), buffer.len(), MADV_NOHUGEPAGE,
          "MADV_NOHUGEPAGE");
#endif
    }
    free(buffer.data());
  }
  buffer.Reset(); // Avoid DCHECK in ~BufferHandle().
}
}
