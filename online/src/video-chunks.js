export const VIDEO_CHUNK_BYTES=1400000;
// D1's 32 MiB RPC bound also counts the serialized binary arguments. A single
// batch of a 7 MB MP4 can exceed it even when every individual BLOB is valid.
// Two chunks keep each call below 2.8 MB of raw media with ample RPC headroom.
// Readiness is committed separately, after every chunk has been acknowledged.
export async function persistVideoChunks(binding,id,bytes){
 if(!/^[a-f0-9]{32}$/.test(id)||!(bytes instanceof Uint8Array)||bytes.length<12||bytes.length>20000000)throw Error('video-persistence-input');
 let pending=[],count=0;
 for(let offset=0;offset<bytes.length;offset+=VIDEO_CHUNK_BYTES){
  pending.push(binding.prepare('INSERT OR REPLACE INTO video_chunks(story_id,position,bytes) VALUES(?,?,?)').bind(id,count++,bytes.slice(offset,offset+VIDEO_CHUNK_BYTES).buffer));
  if(pending.length===2){await binding.batch(pending);pending=[];}
 }
 if(pending.length)await binding.batch(pending);return count;
}
import{store}from'./store.js';
export async function readVideoChunks(binding,id){
 if(!/^[a-f0-9]{32}$/.test(id))throw Error('video-persistence-input');const db=store(binding),parts=[];let position=0,size=0;
 for(;;){
  const rows=await db.all('SELECT position,bytes FROM video_chunks WHERE story_id=? AND position>=? ORDER BY position LIMIT 2',id,position);if(!rows.length)break;
  for(const row of rows){const bytes=new Uint8Array(row.bytes);if(row.position!==position++||bytes.length>VIDEO_CHUNK_BYTES||!bytes.length)throw Error('video-chunk-incomplete');size+=bytes.length;if(size>20000000)throw Error('video-file-large');parts.push(bytes);}
  if(rows.length<2)break;
 }
 const bytes=new Uint8Array(size);let offset=0;for(const part of parts){bytes.set(part,offset);offset+=part.length;}return bytes;
}
