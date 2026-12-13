// Bounded owner diagnostic, not an arbitrary SQL endpoint or an estimate of
// account-wide daily usage. D1 supplies the real rows_read for these queries.
export async function queryCosts(binding){
 const queries=[
  ['source-url-dedup','SELECT 1 FROM stories WHERE source_url=(SELECT source_url FROM stories ORDER BY created_at DESC LIMIT 1) LIMIT 1'],
  ['pending-video-namespace',"SELECT COUNT(*) AS count FROM runtime WHERE key GLOB 'video_source_pending:*'"],
  ['image-circuit-namespace',"SELECT COUNT(*) AS count FROM runtime WHERE key GLOB 'hf_space_circuit:*'"]
  ,['news-capacity-counter','SELECT count FROM story_stats WHERE id=1']
 ];
 const reads=[];
 for(const[name,sql]of queries){const r=await binding.prepare(sql).bind().all();reads.push({name,rowsRead:Number.isFinite(r.meta?.rows_read)?r.meta.rows_read:null,rowsReturned:r.results.length});}
 return{measurement:'fixed-query-meta',dailyUsageMeasured:false,reads};
}
