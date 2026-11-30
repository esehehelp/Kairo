-- CPU counted as measured (issue #57): the most CPU, in millicores, an attempt's container took over the last
-- window its executor sampled (the means between its 15-second samples over 10 minutes), reported only once its
-- samples cover a whole window. Admission counts a lease's CPU up to it, with headroom, never above its reservation.
ALTER TABLE attempt_usage ADD COLUMN cpu_millis BIGINT;
