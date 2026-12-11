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
import{store}from'./store.js';import{Buffer}from'node:buffer';
export async function readVideoChunks(binding,id){
 if(!/^[a-f0-9]{32}$/.test(id))throw Error('video-persistence-input');const db=store(binding),parts=[];let position=0,size=0;
 for(;;){
  // JSON BLOB results expand every byte into a JS number. Read one hex string
  // instead, then decode natively: bounded temporary memory and identical data,
  // including files written before this reader version. No storage migration.
  const rows=await db.all('SELECT position,hex(bytes) AS encoded FROM video_chunks WHERE story_id=? AND position>=? ORDER BY position LIMIT 1',id,position);if(!rows.length)break;
  const row=rows[0];if(row.position!==position++||typeof row.encoded!=='string'||!row.encoded.length||row.encoded.length%2||row.encoded.length>VIDEO_CHUNK_BYTES*2)throw Error('video-chunk-incomplete');
  const bytes=Buffer.from(row.encoded,'hex');if(bytes.length*2!==row.encoded.length)throw Error('video-chunk-incomplete');size+=bytes.length;if(size>20000000)throw Error('video-file-large');parts.push(bytes);
 }
 const bytes=new Uint8Array(size);let offset=0;for(const part of parts){bytes.set(part,offset);offset+=part.length;}return bytes;
}

export async function persistMotionChunks(binding,id,clip,bytes){
 if(!/^[a-f0-9]{32}$/.test(id)||!Number.isInteger(clip)||clip<0||clip>4||!(bytes instanceof Uint8Array)||bytes.length<12||bytes.length>8500000)throw Error('motion-persistence-input');
 await binding.prepare('DELETE FROM motion_clip_chunks WHERE story_id=? AND clip=?').bind(id,clip).run();
 let batch=[];for(let position=0,offset=0;offset<bytes.length;offset+=VIDEO_CHUNK_BYTES,position++){
  batch.push(binding.prepare('INSERT INTO motion_clip_chunks(story_id,clip,position,bytes) VALUES(?,?,?,?)').bind(id,clip,position,bytes.slice(offset,offset+VIDEO_CHUNK_BYTES).buffer));
  if(batch.length===2){await binding.batch(batch);batch=[];}
 }
 if(batch.length)await binding.batch(batch);
}
export async function readMotionChunks(binding,id,clip){
 if(!/^[a-f0-9]{32}$/.test(id)||!Number.isInteger(clip)||clip<0||clip>4)throw Error('motion-persistence-input');
 const db=store(binding),parts=[];let position=0,size=0;
 for(;;){const rows=await db.all('SELECT position,hex(bytes) AS encoded FROM motion_clip_chunks WHERE story_id=? AND clip=? AND position>=? ORDER BY position LIMIT 1',id,clip,position);if(!rows.length)break;
  const row=rows[0];if(row.position!==position++||typeof row.encoded!=='string'||!row.encoded.length||row.encoded.length%2||row.encoded.length>VIDEO_CHUNK_BYTES*2)throw Error('motion-chunk-incomplete');
  const bytes=Buffer.from(row.encoded,'hex');if(bytes.length*2!==row.encoded.length)throw Error('motion-chunk-incomplete');size+=bytes.length;if(size>8500000)throw Error('motion-clip-large');parts.push(bytes);
 }
 return new Uint8Array(Buffer.concat(parts,size));
}
