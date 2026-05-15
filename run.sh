#!/bin/bash

# docker compose run --rm upload_spatial_measures \
#  create_measures \
#  --dfp=world-fishing-827.scratch_amanda_ttl_120.distance_from_port_v20260227 \
#  --dfs=world-fishing-827.gfw_research.distance_from_shore_improved_v20250422 \
#  --bth=world-fishing-827.pipe_static.bathymetry_derived_metrics_etopo2022 \
#  --lm=world-fishing-827.gfw_research.land_mask_100 \
#  --lmnw=world-fishing-827.gfw_research.land_mask_100_nowater \
#  --destination_table=world-fishing-827.scratch_tyler.spatial_measures_clustered_v20260327

# python upload_spatial_measures/create_spatial_measures.py \
#     -dfp world-fishing-827.scratch_amanda_ttl_120.distance_from_port_v20260227 \
#     -dfs world-fishing-827.gfw_research.distance_from_shore_improved_v20250422 \
#     -bth world-fishing-827.pipe_static.bathymetry_derived_metrics_etopo2022_15s_surface_v1 \
#     -lm world-fishing-827.gfw_research.land_mask_100 \
#     -lmnw world-fishing-827.gfw_research.land_mask_100_nowater \
#     --destination_table world-fishing-827.scratch_tyler.spatial_measures_clustered_v20260403

python upload_spatial_measures/check_spatial_measures.py \
    -t world-fishing-827.scratch_tyler.spatial_measures_clustered_v20260403 \
    -o ./output



