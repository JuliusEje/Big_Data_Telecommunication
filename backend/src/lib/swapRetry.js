// The ETL replaces the cell_towers collection atomically (rename staging -> cell_towers, see
// spark/jobs/final_to_mongo.py). A query that is still reading the old collection at that exact moment
// fails with QueryPlanKilled ("collection dropped"). The new collection is already complete then, so
// running the query once more is safe.
const QUERY_PLAN_KILLED = 175;

export async function retryOnSwap(query) {
  try {
    return await query();
  } catch (err) {
    if (err?.code !== QUERY_PLAN_KILLED) throw err;
    return query();
  }
}
