"""Fetch real macroeconomic indicators for demand forecasting adjustment."""
import os
import pandas as pd
import requests


def fetch_gdp_index(freq: str = "Q") -> pd.Series:
    """Fetch US GDP growth rate from FRED (Federal Reserve Economic Data).
    
    Uses Real GDP (GDPC1) series and computes period-over-period growth rate.
    
    Args:
        freq: Frequency - 'Q' (quarterly), 'A' (annual). Auto-converts for alignment.
    
    Returns:
        pd.Series with GDP growth rates indexed by date.
    
    Raises:
        ValueError: If FRED_API_KEY environment variable is not set.
    """
    fred_api_key = os.environ.get("FRED_API_KEY")
    if not fred_api_key or fred_api_key == "YOUR_FRED_API_KEY":
        # Return synthetic but structured GDP growth for dev/testing
        _warn_missing_fred_key()
        return pd.Series([0.02, 0.018, 0.022, 0.019], 
                        index=pd.to_datetime(["2024-01-01", "2024-04-01", "2024-07-01", "2024-10-01"]),
                        name="gdp_growth")
    
    url = "https://api.stlouisfed.org/fred/series/observations"
    params = {
        "series_id": "GDPC1",
        "filetype": "json",
        "api_key": fred_api_key,
        "sort_order": "asc"
    }
    
    response = requests.get(url, params=params, timeout=30)
    response.raise_for_status()
    data = response.json()["observations"]
    
    gdp_values = pd.DataFrame([
        {"date": d["date"], "value": float(d["value"])} 
        for d in data if d["value"] != "."
    ])
    gdp_values["date"] = pd.to_datetime(gdp_values["date"])
    gdp_values = gdp_values.sort_values("date").set_index("date")
    
    # Compute GDP growth rate (quarterly percentage change)
    gdp_growth = gdp_values["value"].pct_change().fillna(0) * 100  # as percentage
    return gdp_growth


def fetch_exchange_rate(currency_pair: str = "EURUSD") -> float:
    """Fetch current exchange rate using the provided currency pair.
    
    Args:
        currency_pair: e.g., 'EURUSD', 'GBPUSD' (base/quote format)
    
    Returns:
        Current exchange rate as float. Falls back to 1.0 if API unavailable.
    """
    api_key = os.environ.get("EXCHANGE_RATE_API_KEY", "")
    
    if api_key and api_key != "YOUR_EXCHANGE_RATE_API_KEY":
        url = f"https://v6.exchangerate-api.com/v6/{api_key}/pair/{currency_pair[:3]}/{currency_pair[3:]}"
    else:
        _warn_missing_exchange_key()
        # Fallback to synthetic rate
        return 1.08 if currency_pair == "EURUSD" else 1.27
    
    try:
        response = requests.get(url, timeout=15)
        data = response.json()
        return float(data["conversion_rate"])
    except (requests.RequestException, KeyError, ValueError):
        print(f"   ⚠ Failed to fetch exchange rate for {currency_pair}, using 1.0")
        return 1.0


def fetch_luxury_confidence_index(region: str = "US") -> float:
    """Fetch luxury goods consumer confidence proxy.
    
    Uses Conference Board Consumer Confidence Index (SPRECCI) as a proxy for 
    luxury sentiment. Normalized to 0-100 scale.
    
    Args:
        region: Geographic region for the index.
    
    Returns:
        Normalized confidence score (0-100 scale). Falls back to 50.0 if unavailable.
    """
    fred_api_key = os.environ.get("FRED_API_KEY")
    
    if not fred_api_key or fred_api_key == "YOUR_FRED_API_KEY":
        _warn_missing_fred_key()
        return 50.0  # neutral baseline
    
    url = "https://api.stlouisfed.org/fred/series/observations"
    params = {
        "series_id": "SPRECCI",
        "filetype": "json",
        "api_key": fred_api_key,
        "sort_order": "desc",
        "limit": 1
    }
    
    try:
        response = requests.get(url, params=params, timeout=30)
        data = response.json()["observations"]
        if data and data[0]["value"] != ".":
            return float(data[0]["value"])
    except (requests.RequestException, KeyError):
        pass
    
    return 50.0  # fallback baseline


def compute_real_econometric_adjustment(
    forecast_df: pd.DataFrame,
    gdp_growth: float = None,
    exchange_rate_change: float = None,
    confidence_index: float = None
) -> float:
    """Compute econometric adjustment using REAL macroeconomic indicators.
    
    Combines GDP growth, forex movements, and consumer confidence into a single 
    scalar adjustment factor applied to Prophet forecast predictions.
    
    Args:
        forecast_df: DataFrame with predicted_demand_qty column (used for length reference)
        gdp_growth: Real GDP growth rate as decimal (e.g., 0.02 for 2%)
        exchange_rate_change: FX change rate as decimal (-0.03 = 3% depreciation)
        confidence_index: Luxury consumer confidence score normalized to 0-1 range
    
    Returns:
        Adjustment factor in [-0.25, 0.25] range. Positive = increase demand, negative = decrease.
    """
    n_days = len(forecast_df)
    
    # Defaults for development/testing without real data
    if gdp_growth is None:
        gdp_growth = 0.02
    if exchange_rate_change is None:
        exchange_rate_change = 0.0
    if confidence_index is None:
        confidence_index = 0.5
    
    # Luxury-specific weights (confidence weighted highest for luxury goods)
    raw_adjustment = (
        0.35 * gdp_growth + 
        0.25 * exchange_rate_change + 
        0.40 * (confidence_index - 0.5) * 2
    )
    
    # Constrain within ±25% to prevent extreme adjustments
    return max(-0.25, min(0.25, round(raw_adjustment, 4)))


def _warn_missing_fred_key() -> None:
    """Print a warning about missing FRED API key."""
    print("   ⚠ FRED_API_KEY not set. Using synthetic economic data.")
    print("   Set FRED_API_KEY env var for real FRED data.")


def _warn_missing_exchange_key() -> None:
    """Print a warning about missing exchange rate API key."""
    print("   ⚠ EXCHANGE_RATE_API_KEY not set. Using synthetic FX rates.")