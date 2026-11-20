// A query still reading the old collection while the ETL swaps it (final_to_mongo) fails with
// QueryPlanKilled. The new collection is already complete then, so retrying once is safe.
const QUERY_PLAN_KILLED = 175;

export async function retryOnSwap(query) {
  try {
    return await query();
  } catch (err) {
    if (err?.code !== QUERY_PLAN_KILLED) throw err;
    return query();
  }
}
