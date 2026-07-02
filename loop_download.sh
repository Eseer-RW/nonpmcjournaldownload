#!/bin/bash
# loop_download.sh — re-run download_non_pmc.py every 3h until enrichment finishes
# This picks up newly-enriched venues automatically.
LOG=/tmp/loop_download.log
ENRICH_PID=317715

echo "loop_download started at $(date)" >> $LOG

while true; do
    echo "" >> $LOG
    echo "=== Run at $(date) ===" >> $LOG
    python3 /home/rwang/download_non_pmc.py --workers 6 >> $LOG 2>&1
    echo "Download pass done at $(date)" >> $LOG

    # Stop looping if enrichment has finished
    if ! kill -0 $ENRICH_PID 2>/dev/null; then
        echo "Enrichment (PID $ENRICH_PID) has finished. Running one final pass." >> $LOG
        python3 /home/rwang/download_non_pmc.py --workers 6 >> $LOG 2>&1
        echo "Final download pass done at $(date)" >> $LOG
        break
    fi

    echo "Sleeping 3h before next download pass…" >> $LOG
    sleep 10800
done

echo "loop_download finished at $(date)" >> $LOG
