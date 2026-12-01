# NIDH examination compliance — interim, not submission evidence

Legend: VERIFIED = user has run and shown evidence; TO VERIFY = implemented but not separately tested; MISSING = not built or tested.

## Milestone 1 / 2
- Reports/diagrams prepared but must be checked for complete submission, correct PDF limits, calculations and real citations. Tech stack is a design selection, not a claim that every national production service runs on the laptop.

## Milestone 3 (20 marks)
- Core (7): VERIFIED 3 RabbitMQ broker cluster / 3 quorum vaccination queues; VERIFIED Yugabyte 3-member cluster (still **verify RF=3 separately**); VERIFIED vaccination API HTTP 202 + processing + district table + dashboard on small batch; VERIFIED reject handling. TO VERIFY: sensor path after extension; MISSING: complete Annex B vaccination generator, load/latency/throughput metrics; MISSING: required district officer/national analyst roles and read audit under Annex B; MISSING: TLS or explicit local limitation/production design.
- Reproducibility and README (4): MISSING one-command cold start + documented DB table and queue setup and prerequisites.
- CONTRIBUTIONS.md (2): MISSING individual work evidence, truthful modifications and self-authorship declaration.
- THIRD_PARTY.md (2): MISSING licences and links for third-party software, container images, templates and generated/AI-assisted materials.
- Demonstration (5): MISSING <=5 min video covering actual success and restart.

## Milestone 4 (20 marks)
- E1: baseline 3 x 10 minutes; E2: burst and step stress; E3: 200 clients 10 min; E4: >=3 faults including F1 or F5; E5: rolling restart 10 min; E6: 3% replay, >=100 concurrent child edits, 500-record batch replayed 3 times. All remain MISSING until personally measured.
- D1: 20 post-ACK node kills and Annex C sent/ACK/DB ID reconciliation: MISSING.
- Scaling model + one measured optimization: MISSING.
- Supervised 20-minute session: examiner-led, cannot be pre-claimed.

## Milestone 5 (20 marks)
- Final report in required formatting and IEEE citations; 12-min individual presentation and 6-min questions. MISSING.
- AI declarations on every milestone, and 7-day synthetic data deletion declaration after panel. MISSING.

**Real priority:** Finish sensor path > correct Annex B generator and role-based security > instrumentation & load/fault testing > reproducibility/video > report/presentation. Nginx is useful for API SPOF, but is not by name a mandated M3 tool; prioritise direct marks first. Never fake supervised results.
