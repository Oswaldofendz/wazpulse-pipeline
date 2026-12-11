// Fixed, additive indexes for existing installations as well as fresh databases.
// One batch per binding/isolate; never run DDL on every feed item or tick.
export const QUERY_INDEXES=[
 'CREATE INDEX IF NOT EXISTS stories_source_url ON stories(source_url)',
 'CREATE INDEX IF NOT EXISTS stories_created ON stories(created_at DESC)',
 'CREATE INDEX IF NOT EXISTS inbox_created ON inbox(created_at DESC,update_id DESC)',
 'CREATE TABLE IF NOT EXISTS story_stats(id INTEGER PRIMARY KEY CHECK(id=1),count INTEGER NOT NULL CHECK(count>=0))',
 'CREATE TRIGGER IF NOT EXISTS story_count_insert AFTER INSERT ON stories BEGIN UPDATE story_stats SET count=count+1 WHERE id=1; END',
 'CREATE TRIGGER IF NOT EXISTS story_count_delete AFTER DELETE ON stories BEGIN UPDATE story_stats SET count=count-1 WHERE id=1; END',
 'INSERT INTO story_stats(id,count) SELECT 1,(SELECT COUNT(*) FROM stories) WHERE NOT EXISTS(SELECT 1 FROM story_stats WHERE id=1)'
];
const initialized=new WeakMap();
export async function ensureQueryIndexes(binding){
 if(!initialized.has(binding))initialized.set(binding,(async()=>{
  // Prepare statements referencing the counter only after its table exists.
  // Initial population and trigger installation commit together in the batch.
  await binding.prepare(QUERY_INDEXES[3]).bind().run();
  return binding.batch(QUERY_INDEXES.filter((_,i)=>i!==3).map(sql=>binding.prepare(sql).bind()));
 })().catch(error=>{initialized.delete(binding);throw error;}));
 await initialized.get(binding);
}
