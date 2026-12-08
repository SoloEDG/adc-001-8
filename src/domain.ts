export type Shard = { id: string; bytes: number; optimizerBytes: number; tensorHash: string }
export type NodeSlot = { id: string; shards: string[]; capacity: number }

export const seedShards: Shard[] = [
  { id: 'S0', bytes: 18, optimizerBytes: 36, tensorHash: 'a91c' },
  { id: 'S1', bytes: 20, optimizerBytes: 40, tensorHash: 'e20f' },
  { id: 'S2', bytes: 16, optimizerBytes: 32, tensorHash: '53b8' },
  { id: 'S3', bytes: 22, optimizerBytes: 44, tensorHash: 'c184' },
  { id: 'S4', bytes: 14, optimizerBytes: 28, tensorHash: '14da' },
  { id: 'S5', bytes: 18, optimizerBytes: 36, tensorHash: '7f33' },
]

export function allocateShards(count: number, shards = seedShards): NodeSlot[] {
  const nodes = Array.from({ length: count }, (_, index) => ({ id: `worker-${String(index + 1).padStart(2, '0')}`, shards: [] as string[], capacity: 96 }))
  shards.forEach((shard, index) => nodes[index % count].shards.push(shard.id))
  return nodes
}

export function checksum(shards: Shard[]): string {
  return shards.map((shard) => shard.tensorHash).join('-')
}
