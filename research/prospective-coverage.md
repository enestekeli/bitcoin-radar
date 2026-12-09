# Prospective coverage diagnostics

The frozen prospective-v1 candidate definition is unchanged: automatically selected adaptive 4h entry only. Other available 4h frames are not treated as candidate decisions. The diagnostic table stores one aggregate per UTC 4h slot inside the fixed observation window (540 slots). It records polling attempts, successful market results, exact latest 4h frame availability, selection, and presence of an entry candidate. Repeated polling does not increase slot coverage. A successful poll requires an analysis and no error, not a low risk assessment.

Completed slot categories distinguish no recorded poll, failed-only polls, successful polls without an exact 4h frame, available but never selected, selected without candidate, and selected with candidate. Categories are based on the best observed state within each slot. This is not process uptime, not proof all signals were seen, and does not resolve unselected future candles. Old databases without the table report unavailable rather than zero coverage. Current partial slots are excluded. Polling counts are diagnostic and cannot establish performance; promotion remains disallowed.

Run after starting the local application in its default shadow-only mode:
`python prospective_review.py opportunities.sqlite3`

No new market requests, historical validation access, strategy changes or virtual fills are introduced by coverage logging. The 90-day candidate and resolution criteria remain unchanged; sparse frame selection may lead to insufficient observations.
