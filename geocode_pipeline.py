# geocode_pipeline.ipynb equivalent content
# =========================
# 1. Dependencies
# =========================
# Note: pip install commands are removed. Ensure that 'aiohttp', 'redis-py>=5.3', and 'pandas' are pre-installed in your environment.
# For Python 3.12 compatibility, avoid using the default redis.Asyncio module; use synchronous Redis calls to prevent SSL VerifyMode issues.

# =========================
# 2. Redis Setup (Synchronous)
# =========================
import redis

# Use standard Redis connection without SSL and without asyncio to avoid Python 3.12 SSL issues
r = redis.Redis(host='localhost', port=6379, db=0, ssl=False)

# =========================
# 3. Geocoder Module
# =========================
import aiohttp
import asyncio

NOMINATIM_URL = 'https://nominatim.openstreetmap.org/search'
HEADERS = {"User-Agent": "geocode-pipeline/1.0 (+https://yourdomain.com)"}

class Geocoder:
    def __init__(self, rate_limit_per_sec: float = 1.0):
        self.rate_limit_per_sec = rate_limit_per_sec
        self.lock = asyncio.Lock()

    async def geocode(self, session, address: str):
        # Synchronous Redis access
        cached = r.get(address)
        if cached:
            return eval(cached)
        params = {"q": address, "format": "json", "limit": 1}
        async with session.get(NOMINATIM_URL, params=params, headers=HEADERS) as resp:
            data = await resp.json()
            if data:
                result = {"address": address, "lat": data[0]["lat"], "lon": data[0]["lon"], "confidence": float(data[0].get("importance",0))}
            else:
                result = {"address": address, "lat": None, "lon": None, "confidence":0.0}
            r.setex(address, 43200, str(result))
            return result

    async def batch_geocode(self, addresses):
        async with aiohttp.ClientSession() as session:
            tasks = [self._rate_limited(session, addr) for addr in addresses]
            return await asyncio.gather(*tasks)

    async def _rate_limited(self, session, addr):
        async with self.lock:
            res = await self.geocode(session, addr)
            await asyncio.sleep(1 / self.rate_limit_per_sec)
            return res

# =========================
# 4. Wealth Index Module
# =========================
import pandas as pd

def calculate_wealth_index(df):
    df_norm = df.copy()
    for col in ["median_income","education_pct","median_home_value"]:
        df_norm[col] = (df[col]-df[col].min())/(df[col].max()-df[col].min())
    df_norm["wealth_index"] = 0.5*df_norm["median_income"] + 0.3*df_norm["median_home_value"] + 0.2*df_norm["education_pct"]
    return df_norm

# =========================
# 5. Main Execution
# =========================
addresses = ["1600 Amphitheatre Parkway, Mountain View, CA", "1 Apple Park Way, Cupertino, CA"]

async def main():
    geocoder = Geocoder()
    results = await geocoder.batch_geocode(addresses)
    df_geo = pd.DataFrame(results)
    df_geo.to_csv("geocoded_results.csv", index=False)
    print("Geocoding Results:")
    print(df_geo)

    # Sample census data
    census_df = pd.DataFrame({
        "median_income": [55000, 120000, 75000],
        "education_pct": [0.3, 0.8, 0.5],
        "median_home_value": [250000, 900000, 500000]
    })
    wealth_df = calculate_wealth_index(census_df)
    wealth_df.to_csv("wealth_index.csv", index=False)
    print("Wealth Index Calculation:")
    print(wealth_df)

# Run main async function
if __name__ == "__main__":
    asyncio.run(main())
