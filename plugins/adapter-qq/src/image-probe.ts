/**
 * Zero-dependency binary header probing for PNG, GIF, WebP, and JPEG (including EXIF
 * orientation width/height swapping) used to annotate QQ Markdown inline images.
 */

const PNG_MIN_BYTES = 24
const PNG_WIDTH_OFFSET = 16
const PNG_HEIGHT_OFFSET = 20
const PNG_SIGNATURE = [0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a] as const

const GIF_MIN_BYTES = 10
const GIF87A_HEADER = 'GIF87a'
const GIF89A_HEADER = 'GIF89a'
const GIF_WIDTH_OFFSET = 6
const GIF_HEIGHT_OFFSET = 8

const WEBP_MIN_BYTES = 30
const RIFF_HEADER = 'RIFF'
const WEBP_HEADER = 'WEBP'
const WEBP_HEADER_OFFSET = 8
const WEBP_CHUNK_OFFSET = 12
const WEBP_VP8X_CHUNK = 'VP8X'
const WEBP_VP8L_CHUNK = 'VP8L'
const WEBP_VP8_CHUNK = 'VP8 '
const WEBP_VP8X_WIDTH_OFFSET = 24
const WEBP_VP8X_HEIGHT_OFFSET = 27
const WEBP_VP8L_SIGNATURE_OFFSET = 20
const WEBP_VP8L_SIGNATURE_BYTE = 0x2f
const WEBP_VP8L_BITS_OFFSET = 21
const WEBP_VP8L_HEIGHT_SHIFT = 14
const WEBP_DIMENSION_MASK_14BIT = 0x3fff
const WEBP_VP8_START_CODE_OFFSET = 23
const WEBP_VP8_START_CODE_0 = 0x9d
const WEBP_VP8_START_CODE_1 = 0x01
const WEBP_VP8_START_CODE_2 = 0x2a
const WEBP_VP8_WIDTH_OFFSET = 26
const WEBP_VP8_HEIGHT_OFFSET = 28

const JPEG_MIN_BYTES = 4
const JPEG_FIRST_SEGMENT_OFFSET = 2
const JPEG_MIN_SEGMENT_SCAN_BYTES = 4
const JPEG_SEGMENT_LENGTH_BYTES = 2
const JPEG_SOF_MIN_DATA_BYTES = 5
const JPEG_SOF_HEIGHT_OFFSET = 1
const JPEG_SOF_WIDTH_OFFSET = 3
const JPEG_SOI_BYTE_0 = 0xff
const JPEG_SOI_BYTE_1 = 0xd8
const JPEG_MARKER_PREFIX = 0xff
const JPEG_MARKER_APP1 = 0xe1
const JPEG_MARKER_SOS = 0xda
const JPEG_MARKER_EOI = 0xd9
const JPEG_STUFFED_ZERO_BYTE = 0x00
const JPEG_RST_MARKER_MIN = 0xd0
const JPEG_RST_MARKER_MAX = 0xd7
const JPEG_ORIENTATION_TAG = 0x0112

const EXIF_HEADER = 'Exif\0\0'
const EXIF_HEADER_BYTES = 6
const EXIF_DEFAULT_ORIENTATION = 1
const EXIF_ORIENTATION_SWAP_MIN = 5
const EXIF_ORIENTATION_SWAP_MAX = 8
const TIFF_HEADER_BYTES = 8
const TIFF_MAGIC_OFFSET = 2
const TIFF_IFD_OFFSET_POS = 4
const TIFF_IFD_COUNT_BYTES = 2
const TIFF_IFD_ENTRY_BYTES = 12
const TIFF_IFD_VALUE_OFFSET = 8
const TIFF_LITTLE_ENDIAN = 0x4949
const TIFF_BIG_ENDIAN = 0x4d4d
const TIFF_MAGIC = 0x002a

const JPEG_SOF_MARKERS: ReadonlySet<number> = new Set([
  0xc0, 0xc1, 0xc2, 0xc3, 0xc5, 0xc6, 0xc7, 0xc9, 0xca, 0xcb, 0xcd, 0xce, 0xcf,
])

const BYTE_SHIFT_8 = 8
const BYTE_SHIFT_16 = 16

/** Probed image format and pixel dimensions. */
export interface ProbedImageMetadata {
  readonly mime: 'image/png' | 'image/jpeg' | 'image/gif' | 'image/webp'
  readonly ext: 'png' | 'jpg' | 'gif' | 'webp'
  readonly width: number
  readonly height: number
}

function toDataView(bytes: Uint8Array): DataView {
  return new DataView(bytes.buffer, bytes.byteOffset, bytes.byteLength)
}

function hasAsciiAt(bytes: Uint8Array, offset: number, text: string): boolean {
  if (offset + text.length > bytes.byteLength) return false
  for (let i = 0; i < text.length; i += 1) {
    if (bytes[offset + i] !== text.charCodeAt(i)) return false
  }
  return true
}

function probePng(bytes: Uint8Array): ProbedImageMetadata | null {
  if (bytes.byteLength < PNG_MIN_BYTES) return null
  for (let i = 0; i < PNG_SIGNATURE.length; i += 1) {
    if (bytes[i] !== PNG_SIGNATURE[i]) return null
  }
  const view = toDataView(bytes)
  const width = view.getUint32(PNG_WIDTH_OFFSET, false)
  const height = view.getUint32(PNG_HEIGHT_OFFSET, false)
  if (width === 0 || height === 0) return null
  return { mime: 'image/png', ext: 'png', width, height }
}

function probeGif(bytes: Uint8Array): ProbedImageMetadata | null {
  if (
    bytes.byteLength < GIF_MIN_BYTES ||
    (!hasAsciiAt(bytes, 0, GIF87A_HEADER) && !hasAsciiAt(bytes, 0, GIF89A_HEADER))
  ) {
    return null
  }
  const view = toDataView(bytes)
  const width = view.getUint16(GIF_WIDTH_OFFSET, true)
  const height = view.getUint16(GIF_HEIGHT_OFFSET, true)
  if (width === 0 || height === 0) return null
  return { mime: 'image/gif', ext: 'gif', width, height }
}

function readUint24LE(view: DataView, offset: number): number {
  return (
    view.getUint8(offset) |
    (view.getUint8(offset + 1) << BYTE_SHIFT_8) |
    (view.getUint8(offset + 2) << BYTE_SHIFT_16)
  )
}

function probeWebp(bytes: Uint8Array): ProbedImageMetadata | null {
  if (
    bytes.byteLength < WEBP_MIN_BYTES ||
    !hasAsciiAt(bytes, 0, RIFF_HEADER) ||
    !hasAsciiAt(bytes, WEBP_HEADER_OFFSET, WEBP_HEADER)
  ) {
    return null
  }
  const view = toDataView(bytes)
  let width = 0
  let height = 0

  if (hasAsciiAt(bytes, WEBP_CHUNK_OFFSET, WEBP_VP8X_CHUNK)) {
    width = readUint24LE(view, WEBP_VP8X_WIDTH_OFFSET) + 1
    height = readUint24LE(view, WEBP_VP8X_HEIGHT_OFFSET) + 1
  } else if (
    hasAsciiAt(bytes, WEBP_CHUNK_OFFSET, WEBP_VP8L_CHUNK) &&
    bytes[WEBP_VP8L_SIGNATURE_OFFSET] === WEBP_VP8L_SIGNATURE_BYTE
  ) {
    const bits = view.getUint32(WEBP_VP8L_BITS_OFFSET, true)
    width = (bits & WEBP_DIMENSION_MASK_14BIT) + 1
    height = ((bits >> WEBP_VP8L_HEIGHT_SHIFT) & WEBP_DIMENSION_MASK_14BIT) + 1
  } else if (
    hasAsciiAt(bytes, WEBP_CHUNK_OFFSET, WEBP_VP8_CHUNK) &&
    bytes[WEBP_VP8_START_CODE_OFFSET] === WEBP_VP8_START_CODE_0 &&
    bytes[WEBP_VP8_START_CODE_OFFSET + 1] === WEBP_VP8_START_CODE_1 &&
    bytes[WEBP_VP8_START_CODE_OFFSET + 2] === WEBP_VP8_START_CODE_2
  ) {
    width = view.getUint16(WEBP_VP8_WIDTH_OFFSET, true) & WEBP_DIMENSION_MASK_14BIT
    height = view.getUint16(WEBP_VP8_HEIGHT_OFFSET, true) & WEBP_DIMENSION_MASK_14BIT
  }

  if (width === 0 || height === 0) return null
  return { mime: 'image/webp', ext: 'webp', width, height }
}

function readExifOrientation(bytes: Uint8Array, segmentStart: number, segmentEnd: number): number {
  const tiffStart = segmentStart + EXIF_HEADER_BYTES
  if (tiffStart + TIFF_HEADER_BYTES > segmentEnd || !hasAsciiAt(bytes, segmentStart, EXIF_HEADER)) {
    return EXIF_DEFAULT_ORIENTATION
  }

  const view = toDataView(bytes)
  const byteOrder = view.getUint16(tiffStart, false)
  let isLittleEndian = false
  if (byteOrder === TIFF_LITTLE_ENDIAN) {
    isLittleEndian = true
  } else if (byteOrder !== TIFF_BIG_ENDIAN) {
    return EXIF_DEFAULT_ORIENTATION
  }

  if (view.getUint16(tiffStart + TIFF_MAGIC_OFFSET, isLittleEndian) !== TIFF_MAGIC) {
    return EXIF_DEFAULT_ORIENTATION
  }
  const ifdStart = tiffStart + view.getUint32(tiffStart + TIFF_IFD_OFFSET_POS, isLittleEndian)
  if (ifdStart + TIFF_IFD_COUNT_BYTES > segmentEnd) return EXIF_DEFAULT_ORIENTATION

  const entryCount = view.getUint16(ifdStart, isLittleEndian)
  for (let i = 0; i < entryCount; i += 1) {
    const entryStart = ifdStart + TIFF_IFD_COUNT_BYTES + i * TIFF_IFD_ENTRY_BYTES
    if (entryStart + TIFF_IFD_ENTRY_BYTES > segmentEnd) break
    if (view.getUint16(entryStart, isLittleEndian) === JPEG_ORIENTATION_TAG) {
      return view.getUint16(entryStart + TIFF_IFD_VALUE_OFFSET, isLittleEndian)
    }
  }
  return EXIF_DEFAULT_ORIENTATION
}

function isStandaloneJpegMarker(marker: number): boolean {
  return (
    marker === JPEG_STUFFED_ZERO_BYTE ||
    (marker >= JPEG_RST_MARKER_MIN && marker <= JPEG_RST_MARKER_MAX)
  )
}

function shouldSwapExifDimensions(orientation: number): boolean {
  return orientation >= EXIF_ORIENTATION_SWAP_MIN && orientation <= EXIF_ORIENTATION_SWAP_MAX
}

function probeJpeg(bytes: Uint8Array): ProbedImageMetadata | null {
  if (
    bytes.byteLength < JPEG_MIN_BYTES ||
    bytes[0] !== JPEG_SOI_BYTE_0 ||
    bytes[1] !== JPEG_SOI_BYTE_1
  ) {
    return null
  }
  const view = toDataView(bytes)
  let offset = JPEG_FIRST_SEGMENT_OFFSET
  let orientation = EXIF_DEFAULT_ORIENTATION
  let width = 0
  let height = 0

  while (offset + JPEG_MIN_SEGMENT_SCAN_BYTES <= bytes.byteLength) {
    if (bytes[offset] !== JPEG_MARKER_PREFIX) {
      offset += 1
      continue
    }
    while (offset < bytes.byteLength && bytes[offset] === JPEG_MARKER_PREFIX) {
      offset += 1
    }
    if (offset >= bytes.byteLength) break
    const marker = view.getUint8(offset)
    offset += 1
    if (marker === JPEG_MARKER_SOS || marker === JPEG_MARKER_EOI) break
    if (isStandaloneJpegMarker(marker)) continue
    if (offset + JPEG_SEGMENT_LENGTH_BYTES > bytes.byteLength) break

    const segmentLength = view.getUint16(offset, false)
    if (segmentLength < JPEG_SEGMENT_LENGTH_BYTES) break
    const segmentStart = offset + JPEG_SEGMENT_LENGTH_BYTES
    const segmentEnd = offset + segmentLength
    if (segmentEnd > bytes.byteLength) break

    if (marker === JPEG_MARKER_APP1 && orientation === EXIF_DEFAULT_ORIENTATION) {
      orientation = readExifOrientation(bytes, segmentStart, segmentEnd)
    } else if (
      JPEG_SOF_MARKERS.has(marker) &&
      segmentStart + JPEG_SOF_MIN_DATA_BYTES <= segmentEnd
    ) {
      height = view.getUint16(segmentStart + JPEG_SOF_HEIGHT_OFFSET, false)
      width = view.getUint16(segmentStart + JPEG_SOF_WIDTH_OFFSET, false)
      break
    }
    offset = segmentEnd
  }

  if (width === 0 || height === 0) return null
  return shouldSwapExifDimensions(orientation)
    ? { mime: 'image/jpeg', ext: 'jpg', width: height, height: width }
    : { mime: 'image/jpeg', ext: 'jpg', width, height }
}

/**
 * Detect image MIME type, extension, and pixel dimensions directly from binary headers
 * without any external dependencies.
 *
 * @param bytes - Raw image bytes.
 * @returns Probed metadata, or `null` when format is unrecognized or truncated.
 */
export function probeImageMetadata(bytes: Uint8Array): ProbedImageMetadata | null {
  return probePng(bytes) ?? probeGif(bytes) ?? probeWebp(bytes) ?? probeJpeg(bytes)
}
