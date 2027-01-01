# Local PyroWave patches

Base: https://github.com/Themaister/pyrowave, the revision recorded in
`../pyrowave-patches/UPSTREAM` (`a32b05e03d70826b19d4d11ff74fe166ed74371b`).
The files the standalone library build and its tests need (CMake, the C API and
codec sources, `shaders/`, `bitstream/`, `pkg-config/`, `tests/`, the Granite
checkout script) are copied with their MIT license. Metal, Android, evaluation
data and the development tools are left out. This directory is generated: it is
exactly that revision plus the numbered patches in `../pyrowave-patches/`.

Granite is not vendored. The patched `checkout_granite.sh` clones Themaister's
Granite at the pinned commit (with Volk and Vulkan-Headers) and applies the
Granite patches in `patches/`; Nix fetches the same revisions and applies the
same files. Pyroshine builds the tree with `scripts/build-pyrowave.sh` and
`nix/pyrowave.nix`. Pyrolight builds its decoder from this directory at a
pinned Pyroshine commit.

The series replaces the former `karsyboy/pyrowave` fork, whose own commits on
top of upstream it reproduces (patches 0001 to 0005), plus the Granite patch
Pyroshine applied on top of the fork (0006) and local fixes/improvements (0007 to 0029).

## Changes from upstream

| Patch | Change | Why |
| --- | --- | --- |
| `0001-decoder-validate-coefficient-packets.patch` | Validate every byte the GPU coefficient unpacker consumes before a packet is queued; reject a sequence header announcing more blocks than the frame holds; copy headers instead of dereferencing unaligned packet memory. The bitstream structures move to `pyrowave_bitstream.hpp`. | The unpacker trusts plane counts and significance bits inside a packet, so a malformed or truncated network packet could make it read past the payload. Clients decode packets from the network. |
| `0002-encoder-size-444-payload-buffer.patch` | The temporary payload buffer is twice as large for 4:4:4, computed in 64 bits. | It is written before rate control trims the frame and was sized for 4:2:0, while 4:4:4 carries twice the coefficient samples. |
| `0003-granite-scaler-overlays-and-sdr-normalization.patch` | `checkout_granite.sh` applies `granite-sdr-normalization.patch` and `granite-scaler-overlay.patch`; `shaders/slangmosh_scaler.hpp` is regenerated from the patched scaler. | PQ input converted for SDR output is normalized to SDR reference white instead of left in nits. Up to two premultiplied layers are composited 1:1 before any transfer function, for late cursor and Steam notification composition without re-rendering the scene. |
| `0004-c-api-1.1-color-metadata-overlays-completion.patch` | C API 1.1.0: `pyrowave_encoder_set_color_metadata`, `pyrowave_encoder_encode_gpu_scaled_overlay`/`_layers`, checked fence waits in every readback call, a failed scaled encode waits for its queued scaler work, `packetize` bounds checks, and a readback GPU stage. | Upstream always writes zero color fields in the sequence header. Pyroshine composites late layers through the scaler. Granite's fence wait reports nothing on failure, so without the checks a lost device looked like success and a failed frame could release a buffer the GPU still read (seen on an RX 9070 XT). Pyroshine requires exactly 1.1.0. |
| `0005-tests-gpu-fixtures-and-stage-benchmark.patch` | CPU packet-validation CTest; GPU overlay and color-pipeline tests (`-DPYROWAVE_GPU_TESTS=ON`); cross-revision codec fixtures (`-DPYROWAVE_CROSS_CODEC_TESTS=ON`, see `tests/README.md`); `pyrowave-stage-bench`. | Regression coverage for patches 0001 to 0004 and bitstream compatibility across builds. |
| `0006-granite-bt2408-reference-white.patch` | Add `granite-sdr-reference-white-203.patch`, applied last: SDR white is 203 nits when converting between SDR and PQ. | BT.2408 reference white, which Pyroshine's compositor and conventional converter use; upstream Granite uses 200. Host code only, so `slangmosh_scaler.hpp` is unchanged. |
| `0007-c-api-p010-range-metadata.patch` | The scaled path writes the limited-range bit only for RGB input, now excluding P010 as well as NV12. | Both are scaled without color conversion and keep their own range; P010 arrived upstream after patch 0004. |
| `0008-granite-rerunnable-patching-in-nested-work-trees.patch` | `checkout_granite.sh` restores Granite's pinned files, then applies each Granite patch inside Granite's checkout (`git apply -p2`). | A re-run failed (the 203-nit patch edits lines the normalization patch adds, so a patched tree neither takes nor reverses it), and inside another work tree (`deps/PyroWave` in Pyrolight, Pyroshine's `target/`) `git apply` resolved the paths against that tree and skipped them, leaving Granite unpatched. |
| `0009-c-api-single-submit-scaled-encode.patch` | Record `pyrowave_encoder_encode_gpu_scaled_inner` scaler work and `pyrowave_encoder_encode_gpu_inner` wavelet encode + readback into a single command buffer and defer `pyrowave_device_wait_semaphore` until submit. | Halves per-frame `vkQueueSubmit` / `amdgpu_cs_ioctl` calls on the scaled encode path and removes the failure-path drain fence because error exits discard the unsubmitted command buffer without queuing GPU reads or leaking pending wait semaphores. |
| `0010-encoder-omit-debug-labels-by-default.patch` | Gate `Encoder::Impl`'s per-pass `snprintf` and `cmd.begin_region` / `cmd.end_region` debug-label markers behind `PYROWAVE_DEBUG_MARKERS`. | Eliminates ~60 `snprintf` and `vkCmd*DebugUtilsLabelEXT` calls per encoded frame in production builds while preserving GPU timestamp queries and bitstream output. |
| `0011-decoder-remove-redundant-idwt-apron-barrier.patch` | Drop the redundant shared-memory barrier in `inverse_transform4x2()` and merge the adjacent `active_lane` blocks in `shaders/idwt.comp`. | Apron source rows and transposed destination rows are disjoint, and `inverse_transform8x2()`'s barrier already finished reading those columns. |
| `0012-decoder-ssbo32-payload-and-apple-moltenvk.patch` | Add a 32-bit SSBO dequantization fallback (`STORAGE_MODE=3`) for SSBO-friendly GPUs without `storageBuffer8BitAccess` and include Apple/MoltenVK in the SSBO-friendly vendor set. | Enables SSBO payload decoding (and UMA direct uploads) on Apple Silicon and Vulkan 1.1 NVIDIA/AMD/Intel GPUs without forcing linear textures. |
| `0013-decoder-uma-direct-payload-uploads.patch` | Allocate per-frame payload and offset ring buffers in `BufferDomain::UMACachedCoherentPreferDevice` on integrated GPUs using SSBO payloads so `decode_packet()` writes directly into mapped GPU memory. | Avoids per-frame CPU staging copies and `COPY->COMPUTE` barriers on integrated GPUs while preserving packet validation and leaving discrete GPUs on staging uploads. |
| `0014-c-api-android-pipeline-cache-reuse.patch` | Under `#ifdef __ANDROID__`, seed Granite's `VkPipelineCache` from a process-wide buffer and save it back (up to 16 MiB) on device destroy when `pipelineBinaries` is unavailable. | Avoids recompiling Vulkan pipelines on stream reconnects on Android builds where Granite's filesystem pipeline cache is disabled. |
| `0015-c-api-reusable-decode-targets.patch` | Add `pyrowave_decode_target`, `pyrowave_decode_target_create`, `pyrowave_decode_target_destroy`, and `pyrowave_decoder_decode_target` (exported in `pyrowave-shared.def`) and test target reuse in `pyrowave_c_interop_test.cpp`. | Lets external command-buffer callers wrap output plane sets once and reuse their image views across decoded frames. |
| `0016-decoder-packed-2x2-wavelets-sparse-idwt.patch` | Pack compute-decoder wavelet levels 0..3 as 2x2 spatial quads in `RGBA16F`/`RGBA32F` images, dispatch packed dequantization only over active high-frequency 32x32 blocks, and use subgroup-ballot block masks with static and per-workgroup LL-only fast paths in packed iDWT. | Cuts decoder GPU time by 30–74% across tested integrated, discrete, mobile, and MoltenVK GPUs while keeping bitstream compatibility. |
| `0017-encoder-fuse-dwt-quant-and-ll-only-wavelets.patch` | Add `shaders/dwt_quant.comp` to quantize high-frequency (and coarsest LL) subbands directly out of DWT shared memory with subgroup-aggregated `payload_data.counter` atomics, and add optional LL-only `WaveletBuffers` allocation (`ll_only = true` in the C API encoder). | Eliminates ~55 MB/frame of 4K high-frequency wavelet image writes and reads, all 42 standalone quantization dispatches, and ~47 MiB of encoder device VRAM while staying bit-for-bit identical to unfused DWT + quant. |
| `0018-encoder-fuse-1to1-rgb-into-dwt-level0.patch` | Add `shaders/dwt_quant_rgb.comp` and `Encoder::encode_rgb` to fuse 1:1 RGB-to-YCbCr conversion (including color transforms, dithering, narrow range, and 0–2 late overlays) directly into DWT Level 0 Y while writing only Cb/Cr planes and lazily allocating `scaler_planes[0]` for the `VideoScaler` fallback. | Eliminates the `VideoScaler::rescale` pass and the 33.2 MB/frame 4K Y intermediate plane round-trip (plus ~16.6 MiB VRAM) on native-resolution RGB streams while preserving Pyrolight bitstream compatibility across all 288 cross-codec matrix cases. |
| `0019-encoder-fuse-444-chroma-into-dwt-level0.patch` | Add a `FUSE_CHROMA_444` variant to `shaders/dwt_quant_rgb.comp` using `shared_chroma[2][20][40]` and a non-unrolled `comp = 0..2` loop so 1:1 4:4:4 RGB streams run Level-0 Y, Cb, and Cr DWT+Quant directly from shared memory, writing only `component_ll_views[0..2][0]`, and lazily allocate `scaler_planes[1..2]` for 4:4:4 only on the `VideoScaler` fallback. | Eliminates the remaining 66.4 MB/frame 4K full-res Cb/Cr round-trip, two 4K dispatches, a barrier, and ~33.2 MiB device VRAM on 1:1 4:4:4 RGB streams while leaving the 4:2:0 variant's LDS footprint and output unchanged. |
| `0020-encoder-frame-tagged-rdo-and-shader-opts.patch` | Version-tag `RDOperation` entries in `bucket_buffer` with a 24-bit monotonic frame epoch so per-frame clears zero only the 8 KiB header and bucket totals instead of the full 16–32 MiB RDO table, and optimize `dwt_quant.comp`, `dwt_quant_rgb.comp`, `analyze_rate_control.comp`, and `block_packing.comp` (integer shift error evaluation, zero-block early outs, VGPR reduction, packed clustered reductions, subgroup-aggregated packing atomics, and register-packed sign-plane writes). | Eliminates 16 MiB (4:2:0) or 32 MiB (4:4:4) per-frame `vkCmdFillBuffer` traffic and cuts encoder wall-clock GPU time by ~0.51 ms at 4K 4:2:0 HDR and ~1.02 ms at 4K 4:4:4 HDR on Radeon 760M with bit-identical decoded output. |
| `0021-encoder-batch-analyze-packing-dispatches-and-pad-chroma-lds.patch` | Precompute per-band workgroup ranges and metadata strides into static device UBOs (`analyze_band_ubo`, `packing_band_ubo`) so `analyze_rdo` and `block_packing` each run in one batched dispatch (with a transient UBO fallback for explicit `quant_scale`), and pad `shared_chroma` in `dwt_quant_rgb.comp` from 40 to 41 columns. | Replaces 84 (4:2:0) or 96 (4:4:4) per-frame Vulkan dispatches and push-constant updates with 2 dispatches, removes 8-way LDS bank conflicts on 4:4:4 vertical chroma loads, and preserves bit-identical decoded output. |
| `0022-encoder-remove-redundant-apron-barrier-and-fix-stage-timings.patch` | Remove the redundant shared-memory barrier inside `forward_transform4x2` in `shaders/dwt_quant.comp` and `shaders/dwt_quant_rgb.comp` (merging the adjacent `active_lane` blocks), factor duplicate `pow(y, vec3(m1))` in `dwt_quant_rgb.comp`'s PQ OETF, and report `time_per_accumulation` in `pyrowave_device_report_performance_stats`. | Cuts 4K DWT GPU time by ~0.10–0.27 ms on Radeon 760M with bit-identical decoded output and prevents per-frame `pyrowave_image_destroy()` frame-context pumps from halving reported GPU stage timings. |
| `0023-encoder-soa-block-stats-meta-planes-and-paired-444-hh.patch` | Pack `num_planes` into bits 24..31 of `BlockMeta.code_word`, lay out `block_stats` as a plane-major structure of arrays (`15 * block_count_8x8` `QuantStats`) so zero blocks skip `block_stats` writes/reads and active blocks read/write coalesced planes, skip `block_stats` reads for zeroed blocks and dead `sign_plane` reads in `block_packing.comp`, and pair 4:4:4 `Y HH0` (wave 1) with `Cb HH0` (wave 0) in `dwt_quant_rgb.comp`. | Cuts 4K wall-clock encode time on Radeon 760M by ~0.65–0.74 ms at 4:2:0 (`Packing` −59–62%, `Analyze` −32–36%) and ~1.25–1.32 ms at 4:4:4 (`Packing` −73–75%, `Analyze` −37–48%, `DWT` −10%) with bit-identical decoded output on Radeon 760M and RX 5700 XT. |
| `0024-granite-cache-format-properties.patch` | Add `granite-cache-format-properties.patch` to cache static `vkGetPhysicalDeviceFormatProperties2` (when `pNext == nullptr`) and external-memory `vkGetPhysicalDeviceImageFormatProperties2` results inside Granite `Vulkan::Device` (bounded at 256 entries per cache, protected by a dedicated mutex released during driver queries). | Eliminates repeated per-frame format queries during DMA-BUF import (`pyrowave_image_create`): 100% of steady-state RADV temporary allocations (~3,438 per 15 s / ~240/s) and ~0.85% of benchmark CPU (~1.7% of production threads) at 4K120 HDR. Host code only; no shader changes. |
| `0025-encoder-coarse-first-record-info.patch` | Split `block_packing.comp` into coarse-first (`level == 4`) and detail (`level 3..0`) dispatches separated by a compute barrier, emit a GPU-written `record_info` header (`coarse_words`, `total_words`, `non_zero_blocks`) and 1-bit-per-word record-start bitmask in `RecordInfo` (binding 7), and add C API 1.2.0 `pyrowave_encoder_get_mapped_record_frame`. | Lets `RecordFramed` and `NativeWireV1` packetize directly with one sequential `memcpy`, O(1) `critical_packets`, and zero `meta` table scan or per-block header walks across cold GPU-DMA'd memory while keeping the bitstream and decoder 100% compatible. |
| `0026-shaders-regenerate-slangmosh.patch` | Regenerate `shaders/slangmosh.hpp` once at the end of the series for the shader changes in `0012`, `0016`–`0023`, and `0025` (matching `slangmosh.sh`). | Keeps shader patches reviewable without duplicating the generated SPIR-V header diff in every patch; reconstructed output is byte-for-byte identical. |
| `0027-granite-disable-bda-for-video.patch` | Add `granite-disable-bda-for-video.patch` to disable `bufferDeviceAddress`, `descriptorIndexing`, `descriptorBuffer`, and `descriptorHeap` (and their `vk12_features` / extension sub-bits) when `CONTEXT_CREATION_ENABLE_VIDEO_FEATURE_ONLY_BIT` is set. | PyroWave uses standard descriptor sets and never uses BDA or bindless descriptors; disabling them removes `SHADER_DEVICE_ADDRESS` tags from internal allocations and enables per-CS DMA-BUF BO tracking in patched RADV so cached imports stay out of `global_bo_list`. Host code only; no shader changes. |
| `0028-c-api-skip-unused-default-views-in-wrap-view.patch` | Set `IMAGE_MISC_NO_DEFAULT_VIEWS_BIT` in `wrap_view()` before calling `device->wrap_image()`. | Every caller of `wrap_view()` creates its own explicit `ImageView` and never accesses `wrapped_image->get_view()`; skipping default views eliminates an unused `vkCreateImageView` + `vkDestroyImageView` pair on every encoded frame. Host code only; no shader changes. |
| `0029-c-api-reuse-imported-image-views.patch` | Reuse the first scaled-input view for each live PyroWave-owned import; leave unregistered images and alternate views on the existing temporary-view path. | Avoid recreating a Vulkan image view for repeated frames without relying on a recyclable raw image handle as a lifetime identity. |
| `0030-granite-skip-graphics-state-clear-for-compute-cmd.patch` | Add `granite-skip-graphics-state-clear-for-compute-cmd.patch` to skip Granite's explicit `pipeline_state.static_state` clear in the command-buffer constructor and the `index_state` / `vbo.buffers` clears in `begin_context()` for `Type::AsyncCompute`. | Compute command buffers cannot enter a render pass or issue graphics draw commands, so these graphics-only clears are unused. The shared descriptor-binding cache clears remain in place. Avoids 56 bytes of graphics-state clearing each compute context reset and 16 bytes on command-buffer construction; the 16-byte static state remains zero from `pipeline_state`'s aggregate initialization. |

Candidates for upstream: 0001, 0002 and the checked-completion part of 0004 fix
upstream defects with no API change. The color-metadata setter fills fields the
bitstream specification already defines. The overlay layers and the Granite
patches are Pyroshine features that upstream may not want. Drop a patch once
upstream provides its behavior; when only the overlay and Granite patches
remain, the series is still needed, because Pyroshine's late composition uses
them.

## Updating

Never edit this directory by hand. Follow the shared
[maintenance workflow](../README.md) for patch creation, upstream review,
regeneration and drift checks.

```sh
scripts/vendor-pyrowave.sh
scripts/vendor-pyrowave.sh --check
scripts/vendor-pyrowave.sh --test
```

A patch that changes a Granite shader must regenerate `shaders/slangmosh_scaler.hpp`
with `slangmosh` (see `slangmosh.sh`) in the same patch. Upstream regenerates
`shaders/slangmosh.hpp` itself; take its copy. When the base moves, check that
upstream did not change the C API 1.0 functions the patches build on, and that
Pyrolight's pinned decoder still accepts the bitstream.

## Validation

`scripts/vendor-pyrowave.sh --test` builds the tree with
`scripts/build-pyrowave.sh` and runs the CPU packet-validation test. GPU checks
reuse the copy that script prepares (with Granite checked out and patched), so
the generated tree stays clean:

```sh
scripts/build-pyrowave.sh /tmp/pw /tmp/pw/install
cmake -S /tmp/pw/src -B /tmp/pw/gpu -DCMAKE_BUILD_TYPE=Release \
  -DPYROWAVE_GPU_TESTS=ON -DPYROWAVE_CROSS_CODEC_TESTS=ON
cmake --build /tmp/pw/gpu --parallel
(cd /tmp/pw/gpu && ctest --output-on-failure && ./pyrowave-c-test && ./pyrowave-c-interop-test)
```

`pyrowave-cross-codec-test` decodes `tests/fixtures/` and encodes and decodes
across a previous build, which confirms that the bitstream stays compatible.
Pyroshine's FFI load test (`ffi_loads_pinned_api`) checks the installed library;
the stream checks are in [PyroWave](../../docs/PYROWAVE.md).
