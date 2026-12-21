#!/bin/bash

docker exec skypulse-spark bash -lc '
pkill -TERM -f "[e]vent_activity.py" || true
pkill -TERM -f "[t]rending_hashtags.py" || true
pkill -TERM -f "[t]rending_links.py" || true
pkill -TERM -f "[l]anguage_distribution.py" || true
pkill -TERM -f "[t]op_liked_posts.py" || true
'

echo "Stop signals sent to dashboard jobs."
