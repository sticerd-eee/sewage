# River proximity, overflow infrastructure and distance decay

## What changes at 250 m

The river lookup matched all 166,192 sales and 46,424 rental listings in the 250 m sample before fixed-effect exclusions. One overflow site was within 250 m of 130,913 sales and 34,351 listings. The one-site comparison changes the sample, so it has its own unadjusted benchmark.

The table gives the log-price coefficient on one additional spill per week, with 1 km Conley standard errors in parentheses. All columns include LSOA fixed effects and property characteristics. The last two columns add district-by-year and common calendar-quarter fixed effects.

| Additional controls | Sales, no time controls | Rentals, no time controls | Sales, spec 7 | Rentals, spec 7 |
|---|---:|---:|---:|---:|
| None | −0.01074 (0.00426) | −0.02964 (0.00547) | 0.00022 (0.00453) | −0.00304 (0.00332) |
| River distance, linear | −0.01149 (0.00426) | −0.02966 (0.00513) | −0.00052 (0.00453) | −0.00287 (0.00325) |
| River distance bands | −0.01234 (0.00427) | −0.03098 (0.00559) | −0.00141 (0.00454) | −0.00419 (0.00333) |
| River bands and linear distance to nearest overflow | −0.01296 (0.00428) | −0.03199 (0.00565) | −0.00202 (0.00455) | −0.00502 (0.00337) |
| Also control for the number of sites | −0.01061 (0.00484) | −0.03166 (0.00653) | 0.00228 (0.00506) | −0.00016 (0.00353) |
| Interacted distance bands and site-count groups | −0.01066 (0.00476) | −0.03495 (0.00627) | 0.00187 (0.00496) | −0.00479 (0.00385) |
| One site, no extra controls | −0.01381 (0.00595) | −0.05185 (0.01284) | 0.00366 (0.00622) | −0.00129 (0.00534) |
| One site, interacted distance bands | −0.01442 (0.00594) | −0.05275 (0.01233) | 0.00304 (0.00621) | −0.00203 (0.00531) |

River and overflow distance controls make the negative coefficients slightly larger in magnitude in the models without time controls. With district-by-year and seasonality controls, every 95% interval in this comparison covers zero. Adding a linear site count to the two-distance model moves the rental coefficient from −0.00502 to −0.00016. With interacted distance bands and site-count groups it is −0.00479. Site counts help distinguish spill intensity from the amount of nearby infrastructure. Their inclusion changes the comparison to properties with similar infrastructure.

## Does a nearby spill matter more?

The five bands give little support for a larger price discount close to an overflow. In the full 1 km samples the point estimates are **positive** nearest the property. They change sign after controlling for the number of sites in each band. Only 2,250 sales and 667 listings in those samples have a positive rate within 50 m before fixed-effect exclusions.

All rows below use specification 7. The contrast is the innermost slope minus the outermost slope, with its Conley standard error. The last column tests equality of all five slopes.

| Market and sample | Site counts | 0–50 m | 50–100 m | 100–250 m | 250–500 m | 500–1,000 m | Contrast (SE) | Joint p |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| Sales, full 1 km | No | 0.0359 | 0.0179 | 0.0048 | −0.0029 | −0.0038 | 0.0397 (0.0211) | 0.048 |
| Sales, full 1 km | Yes | −0.0120 | 0.0076 | 0.0030 | −0.0035 | −0.0022 | −0.0098 (0.0294) | 0.699 |
| Sales, common | No | 0.0359 | 0.0139 | 0.0012 | 0.0020 | −0.0036 | 0.0395 (0.0224) | 0.247 |
| Sales, common | Yes | −0.0120 | 0.0091 | 0.0056 | 0.0041 | 0.0003 | −0.0123 (0.0302) | 0.880 |
| Rentals, full 1 km | No | 0.0298 | 0.0151 | 0.0049 | −0.0035 | −0.0011 | 0.0308 (0.0160) | 0.0065 |
| Rentals, full 1 km | Yes | −0.0335 | 0.0024 | −0.0035 | −0.0057 | −0.0009 | −0.0326 (0.0266) | 0.249 |
| Rentals, common | No | 0.0190 | 0.0141 | −0.0036 | −0.0113 | 0.0056 | 0.0134 (0.0176) | <0.001 |
| Rentals, common | Yes | 0.0004 | 0.0105 | −0.0021 | −0.0124 | 0.0035 | −0.0032 (0.0173) | 0.022 |

The common rental sample shows variation across bands even after controlling for site counts. The most negative association occurs at 250–500 m (−0.01244 with SE 0.00485). That pattern is non-monotone, and every near-minus-far 95% interval in the table covers zero.

## Weighting nearby sites

These are approximate percentage changes per residual standard deviation of each exposure measure, calculated as 100 × slope × residual standard deviation. Parentheses give similarly scaled standard errors. Each row uses specification 7. The common sample has 114,080 sales and 26,485 listings after fixed-effect exclusions. The full 1 km samples include many properties without any site within 250 m.

| Market | Sample | Radius | N | Equal weights | Inverse distance | Exponential decay |
|---|---|---:|---:|---:|---:|---:|
| Sales | Full | 250 m | 165,704 | 0.010 (0.208) | 0.247 (0.209) | 0.233 (0.221) |
| Sales | Full | 500 m | 523,191 | −0.010 (0.154) | 0.336 (0.150) | 0.377 (0.153) |
| Sales | Full | 1 km | 1,108,909 | −0.212 (0.106) | 0.105 (0.104) | 0.225 (0.104) |
| Sales | Common | 250 m | 114,080 | 0.106 (0.214) | 0.416 (0.225) | 0.386 (0.224) |
| Sales | Common | 500 m | 114,080 | 0.176 (0.236) | 0.463 (0.227) | 0.448 (0.227) |
| Sales | Common | 1 km | 114,080 | −0.078 (0.239) | 0.407 (0.224) | 0.432 (0.226) |
| Rentals | Full | 250 m | 45,361 | −0.131 (0.144) | 0.167 (0.158) | 0.117 (0.168) |
| Rentals | Full | 500 m | 134,077 | −0.113 (0.092) | 0.200 (0.097) | 0.264 (0.104) |
| Rentals | Full | 1 km | 268,851 | −0.062 (0.077) | 0.128 (0.068) | 0.175 (0.073) |
| Rentals | Common | 250 m | 26,485 | 0.094 (0.144) | 0.375 (0.154) | 0.347 (0.159) |
| Rentals | Common | 500 m | 26,485 | −0.407 (0.148) | 0.248 (0.162) | 0.256 (0.170) |
| Rentals | Common | 1 km | 26,485 | 0.051 (0.177) | 0.323 (0.159) | 0.274 (0.168) |

Putting more weight on closer sites produces positive estimates in both markets across all three radii in specification 7. Using a 10 m minimum for inverse-distance weights changes these scaled estimates by at most 0.011 percentage points. The common-sample rental estimate at 500 m changes sign across weighting schemes, even with exactly the same transactions. These are associations that can reflect unmeasured differences among sites and neighbourhoods.

## Reading the spatial results

Run `Rscript docs/reports/2026-12-13-001-hedonic-diagnostics/spatial.R` after `prepare.R` from the repository root. The script uses the coordinate lookup created by [the river analysis](../2026-12-09-001-public-attention-updown-river/build_spatial_caches.R) and writes [aggregate estimates](results/spatial.json). The river measure is straight-line distance from integer British National Grid coordinates to the nearest mapped inland river. It may differ from the distance to the watercourse that receives a given discharge. Overflow distances come from the transaction–site matches.

| Variant | Specification |
|---|---|
| `geo_base`, `river_linear`, `river_bins` | Matched benchmark, then separately add river distance in 100 m units or bands ending at 50, 100, 250, 500 and 1,000 m, plus a final band above 1 km. |
| `cso_linear`, `sites_linear` | Separately add distance to the nearest overflow in 100 m units or the number of sites within 250 m. |
| `river_cso`, `river_cso_n` | Add linear distance to the nearest overflow to the river bands, then also add the number of sites. |
| `geo_bands`, `geo_flexible` | Add river bands, five 50 m overflow bands and site-count groups of 1, 2 and 3+. The flexible model interacts the two sets of distance bands. |
| `geo_one_base`, `geo_one_flexible` | Restrict to one site and compare the baseline with the interacted distance bands. |
| `{flat,idw,floor10,exp}_{250,500,1000}_{max,common}` | Sum site-specific weekly rates within the radius, weighting each by 1, 100/d, 100/max(d,10), or 2^(−d/100), with d in metres. |
| `rings_{max,common}`, `rings_counts_{max,common}` | Enter five separate ring totals jointly. The second version also controls for the number of sites in each ring. |

The 1 km transaction–site tables supply each pair once. At each radius the script keeps only transactions that pass the existing coverage check at that radius. It verifies all included rates are known, the pair count matches the published site count and unweighted exposure matches the published weekly rate. An empty ring contributes zero because it contains no site. Unknown exposure excludes the transaction at that radius. The `max` sample uses all eligible transactions at each radius. The `common` sample intersects the transaction IDs eligible at all three radii, holding the comparison population fixed.

All weights give sums. A unit of inverse-distance-weighted exposure corresponds to one additional weekly event at 100 m. The exponential weight halves every 100 m, so a weekly event at 100 m adds 0.5 units. Compare weighted models on a common scale using `b × sd_x` and `se × sd_x`, where `sd_x` is the residual exposure standard deviation after the model's other controls. This describes the size of a typical change in identifying variation. The physical change associated with one standard deviation still varies by model.

The terms `r50`, `r100`, `r250`, `r500` and `r1000` give the slope for 0–50, 50–100, 100–250, 250–500 and 500–1,000 m, respectively, including each upper endpoint. The `near_minus_far` row subtracts the last slope from the first using their full covariance. Its `p_equal` field reports a separate four-degree-of-freedom Wald test of equality across **all five** slopes. These exploratory tests have no multiple-comparison adjustment. A difference among slopes alone does not establish a monotone gradient.
