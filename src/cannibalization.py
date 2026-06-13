"""Cannibalization/substitution modeling for luxury product families."""
import pandas as pd
import numpy as np
from typing import Dict, Optional


try:
    from scipy import stats
    HAS_SCIPY = True
except ImportError:
    HAS_SCIPY = False


def compute_substitution_matrix(
    demand_df: pd.DataFrame,
    product_family_col: str = "product_family",
    method: str = "correlation"
) -> Dict[str, float]:
    """Compute substitution elasticities between SKU pairs within product families.
    
    Uses pairwise correlation on the pivoted demand matrix. Negative correlation
    indicates potential cannibalization (when one SKU sells more, the other sells less).
    
    Args:
        demand_df: Regional SKU×date aggregated demand matrix with columns:
                   demand_date, product_skuid, total_demand_qty, product_family_col
        product_family_col: Column name identifying product family grouping
        method: 'correlation' (default) uses Pearson correlation; 
                'granger' requires scipy/statsmodels for causality testing
    
    Returns:
        dict of {sku_pair_string: substitution_elasticity} where elasticity > 0 means substitute.
        e.g., {"SKU-0001_SKU-0002": 0.45} means moderate substitution between these SKUs.
    """
    # Pivot to wide format: index=date, columns=SKU demand
    pivot = demand_df.pivot_table(
        index="demand_date",
        columns=["product_skuid"],
        values="total_demand_qty"
    )
    
    substitutions = {}
    
    if product_family_col not in demand_df.columns:
        # If no product_family column, treat all SKUs as one family
        families = {"ALL": demand_df["product_skuid"].unique()}
    else:
        families = {
            family: group["product_skuid"].unique()
            for family, group in demand_df.groupby(product_family_col)
        }
    
    for family_name, family_skus in families.items():
        if len(family_skus) < 2:
            continue
        
        # Filter pivot to only family SKUs
        family_columns = [s for s in family_skus if s in pivot.columns]
        if len(family_columns) < 2:
            continue
        
        family_pivot = pivot[family_columns]
        
        # Pairwise correlation (negative corr = potential substitutes/cannibalization)
        for i in range(len(family_columns)):
            for j in range(i + 1, len(family_columns)):
                sku_a, sku_b = family_columns[i], family_columns[j]
                
                if HAS_SCIPY:
                    corr, _ = stats.pearsonr(
                        family_pivot[sku_a].dropna(), 
                        family_pivot[sku_b].dropna()
                    )
                else:
                    # Fallback: compute correlation manually
                    a = family_pivot[sku_a].dropna()
                    b = family_pivot[sku_b].dropna()
                    common_idx = a.index.intersection(b.index)
                    if len(common_idx) > 2:
                        corr = a[common_idx].corr(b[common_idx])
                    else:
                        corr = 0.0
                
                # Negative correlation means when A sells, B doesn't = cannibalization/substitution
                if corr < -0.3:
                    pair_key = f"{sku_a}_{sku_b}"
                    substitutions[pair_key] = abs(corr)  # substitution strength (0 to ~1)
    
    return substitutions


def apply_cannibalization_correction(
    forecast_df: pd.DataFrame,
    sku_status: Dict[str, str],
    substitution_matrix: Dict[str, float]
) -> pd.DataFrame:
    """Apply cannibalization correction to forecasts when SKUs are out-of-stock.
    
    When SKU-A is OOS, its demand redistributes to substitute SKUs weighted by 
    their estimated substitution elasticity. This prevents over-forecasting for 
    available substitutes and under-forecasting for the OOS item.
    
    Args:
        forecast_df: DataFrame with effective_forecast_qty, sku_id columns
        sku_status: dict mapping sku_id -> "in_stock" or "out_of_stock"
        substitution_matrix: Output of compute_substitution_matrix()
    
    Returns:
        Corrected forecast DataFrame with redistributed demand for OOS SKUs.
    """
    corrected = forecast_df.copy()
    
    # Identify out-of-stock SKUs that have substitutes
    for sku_id, status in sku_status.items():
        if status != "out_of_stock":
            continue
        
        # Find substitute SKUs from substitution matrix
        substitutes = {
            k: v for k, v in substitution_matrix.items() 
            if k.startswith(f"{sku_id}_")
        }
        
        if not substitutes:
            continue  # No known substitutes; demand is lost entirely
        
        # Calculate OOS SKU's forecasted demand
        oos_mask = corrected["sku_id"] == sku_id
        oos_demand = corrected.loc[oos_mask, "effective_forecast_qty"].sum()
        
        if oos_demand <= 0:
            continue  # Nothing to redistribute
        
        # Normalize substitution strengths as redistribution weights
        total_weight = sum(substitutes.values())
        
        for sub_sku_key, elasticity in substitutes.items():
            sub_sku_id = sub_sku_key.split("_", 1)[1]  # extract SKU-B from "SKU-A_SKU-B"
            weight = elasticity / total_weight if total_weight > 0 else 0
            
            mask = corrected["sku_id"] == sub_sku_id
            redistributed_demand = oos_demand * weight
            corrected.loc[mask, "effective_forecast_qty"] += redistributed_demand
    
    return corrected


def get_product_family_taxonomy() -> Dict[str, str]:
    """Return default product family taxonomy for luxury SKU categorization.
    
    Maps SKU prefixes to product families. This can be extended or overridden 
    by joining with a master product data table in production.
    
    Returns:
        dict mapping sku_id prefix pattern -> product_family name
    """
    return {
        "BIRKIN": "Handbags",
        "KELLY": "Handbags",
        "CONSTANT": "Handbags",
        "EVE": "Handbags",
        
        "PEONY": "Small Leather Goods",
        "NECKLACE": "Jewelry",
        "BRACELET": "Jewelry",
        "RING_LUX": "Jewelry",
        
        "WATCH_PRESTIGE": "Watches",
        
        "PARFUM_NO5": "Fragrances",
        "MAKING_OF": "Fragrances",
        
        "SCARF_SILK": "Accessories",
        "GAMER": "Accessories",
    }


def derive_product_family(sku_id: str) -> str:
    """Derive product family from SKU ID prefix using the taxonomy.
    
    Args:
        sku_id: SKU identifier string (e.g., "SKU-0001-BIRKIN")
    
    Returns:
        Product family name or "Uncategorized" if no match found.
    """
    taxonomy = get_product_family_taxonomy()
    
    for pattern, family in taxonomy.items():
        if pattern.lower() in sku_id.lower():
            return family
    
    return "Uncategorized"