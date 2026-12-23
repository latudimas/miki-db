const CRC32_POLYNOMIAL = 0xedb88320;

const buildCrc32Table = (): Uint32Array => {
  const table = new Uint32Array(256);
  for (let index = 0; index < 256; index += 1) {
    let value = index;
    for (let bit = 0; bit < 8; bit += 1) {
      value = (value & 1) !== 0 ? (value >>> 1) ^ CRC32_POLYNOMIAL : value >>> 1;
    }
    table[index] = value >>> 0;
  }
  return table;
};

const CRC32_TABLE = buildCrc32Table();

export const crc32 = (data: Uint8Array): number => {
  let crc = 0xffffffff;
  for (let index = 0; index < data.byteLength; index += 1) {
    const byte = data[index]!;
    const tableEntry = CRC32_TABLE[(crc ^ byte) & 0xff]!;
    crc = (crc >>> 8) ^ tableEntry;
  }
  return (crc ^ 0xffffffff) >>> 0;
};
