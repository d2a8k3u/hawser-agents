--
-- PostgreSQL database dump
--


-- Dumped from database version 17.12 (Debian 17.12-1.pgdg13+1)
-- Dumped by pg_dump version 17.12 (Debian 17.12-1.pgdg13+1)

SET statement_timeout = 0;
SET lock_timeout = 0;
SET idle_in_transaction_session_timeout = 0;
SET transaction_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;

SET default_tablespace = '';

SET default_table_access_method = heap;

--
-- Name: hawser_agents_entries; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.hawser_agents_entries (
    seq integer NOT NULL,
    tenant text NOT NULL,
    run_id text NOT NULL,
    entry text NOT NULL
);


--
-- Name: hawser_agents_runs; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.hawser_agents_runs (
    tenant text NOT NULL,
    run_id text NOT NULL,
    next_seq bigint NOT NULL,
    epoch bigint NOT NULL,
    journal_version smallint NOT NULL,
    closed boolean DEFAULT false NOT NULL,
    parent_run_id text,
    parent_effect bigint,
    created_at timestamp with time zone NOT NULL,
    closed_at timestamp with time zone,
    CONSTRAINT hawser_agents_runs_closed_at CHECK ((closed = (closed_at IS NOT NULL))),
    CONSTRAINT hawser_agents_runs_parent CHECK (((parent_run_id IS NULL) = (parent_effect IS NULL)))
);


--
-- Name: hawser_agents_schema; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.hawser_agents_schema (
    id boolean DEFAULT true NOT NULL,
    version integer NOT NULL,
    CONSTRAINT hawser_agents_schema_id_check CHECK (id)
);


--
-- Name: hawser_agents_tenants; Type: TABLE; Schema: public; Owner: -
--

CREATE TABLE public.hawser_agents_tenants (
    tenant text NOT NULL,
    open_runs integer NOT NULL,
    CONSTRAINT hawser_agents_tenants_open_runs_check CHECK ((open_runs >= 0))
);


--
-- Data for Name: hawser_agents_entries; Type: TABLE DATA; Schema: public; Owner: -
--

INSERT INTO public.hawser_agents_entries VALUES (0, 'acme', 'trim', '{"agent":{"instructions":"Answer briefly.","model":"claude-haiku-4-5","name":"assistant","runtime":{"budgets":{"model_calls":50,"steps":25,"tool_calls_per_tool":20},"chain":[{"context_window":1000000,"max_output_tokens":1,"model":"claude-haiku-4-5","provider":"anthropic"}],"retry":{"base_ms":500,"cap_ms":30000,"max_retries":3},"trim_margin_pct":0},"tools":[{"description":"Return the text unchanged","name":"echo","parameters":{"properties":{"text":{"type":"string"}},"required":["text"],"type":"object"}}]},"input":"Echo both report sections, then say done.","run_id":"trim","seq":0,"tenant":"acme","type":"run_started","v":1}');
INSERT INTO public.hawser_agents_entries VALUES (1, 'acme', 'trim', '{"attempt":0,"model":"claude-haiku-4-5","seq":1,"type":"model_called","v":1}');
INSERT INTO public.hawser_agents_entries VALUES (2, 'acme', 'trim', '{"effect":1,"response":{"content":[{"provider":"anthropic","type":"opaque","value":{"signature":"sig-first","thinking":"Echo the first section now.","type":"thinking"}},{"arguments":{"text":"First section. Revenue grew in every region this quarter, led by strong subscription renewals in the north and a recovering retail channel in the south. Costs stayed flat because the new warehouse contract offset higher freight prices, and the team closed the quarter with a small operating surplus."},"id":"echo_first","name":"echo","type":"tool_call"}],"usage":{"estimated":true,"input_tokens":87,"output_tokens":181}},"seq":2,"type":"model_responded","v":1}');
INSERT INTO public.hawser_agents_entries VALUES (3, 'acme', 'trim', '{"call_id":"echo_first","seq":3,"tool":"echo","type":"tool_called","v":1}');
INSERT INTO public.hawser_agents_entries VALUES (4, 'acme', 'trim', '{"effect":3,"output":{"text":"First section. Revenue grew in every region this quarter, led by strong subscription renewals in the north and a recovering retail channel in the south. Costs stayed flat because the new warehouse contract offset higher freight prices, and the team closed the quarter with a small operating surplus."},"seq":4,"type":"tool_returned","v":1}');
INSERT INTO public.hawser_agents_entries VALUES (5, 'acme', 'trim', '{"attempt":0,"model":"claude-haiku-4-5","seq":5,"type":"model_called","v":1}');
INSERT INTO public.hawser_agents_entries VALUES (6, 'acme', 'trim', '{"effect":5,"response":{"content":[{"provider":"anthropic","type":"opaque","value":{"signature":"sig-second","thinking":"The first section came back unchanged, so the echo tool works as described. The second section is the remaining part of the report. It covers hiring, the product roadmap, customer support and the board request about cloud spending. I will pass it to the echo tool exactly as written, without shortening or rephrasing any sentence, and then confirm that both sections were echoed.","type":"thinking"}},{"arguments":{"text":"Second section. Hiring slowed to replace departures only, while the product roadmap moved the reporting dashboard ahead of the mobile release. Customer support response times improved after the queue changes, and the board asked for a fuller forecast of next year''s cloud spending before the budget review."},"id":"echo_second","name":"echo","type":"tool_call"}],"usage":{"estimated":true,"input_tokens":387,"output_tokens":301}},"seq":6,"type":"model_responded","v":1}');
INSERT INTO public.hawser_agents_entries VALUES (7, 'acme', 'trim', '{"call_id":"echo_second","seq":7,"tool":"echo","type":"tool_called","v":1}');
INSERT INTO public.hawser_agents_entries VALUES (8, 'acme', 'trim', '{"effect":7,"output":{"text":"Second section. Hiring slowed to replace departures only, while the product roadmap moved the reporting dashboard ahead of the mobile release. Customer support response times improved after the queue changes, and the board asked for a fuller forecast of next year''s cloud spending before the budget review."},"seq":8,"type":"tool_returned","v":1}');
INSERT INTO public.hawser_agents_entries VALUES (9, 'acme', 'trim', '{"dropped":2,"from_seq":2,"seq":9,"to_seq":4,"type":"history_trimmed","v":1}');
INSERT INTO public.hawser_agents_entries VALUES (10, 'acme', 'trim', '{"attempt":0,"model":"claude-haiku-4-5","seq":10,"type":"model_called","v":1}');
INSERT INTO public.hawser_agents_entries VALUES (11, 'acme', 'trim', '{"effect":10,"response":{"content":[{"text":"Done.","type":"text"}],"usage":{"estimated":true,"input_tokens":348,"output_tokens":21}},"seq":11,"type":"model_responded","v":1}');
INSERT INTO public.hawser_agents_entries VALUES (12, 'acme', 'trim', '{"output":"Done.","seq":12,"type":"run_completed","v":1}');
INSERT INTO public.hawser_agents_entries VALUES (0, 'acme', 'approval', '{"agent":{"instructions":"Answer briefly.","model":"claude-haiku-4-5","name":"assistant","runtime":{"budgets":{"model_calls":50,"steps":25,"tool_calls_per_tool":20},"chain":[{"context_window":1000000,"max_output_tokens":1,"model":"claude-haiku-4-5","provider":"anthropic"}],"retry":{"base_ms":500,"cap_ms":30000,"max_retries":3},"trim_margin_pct":0},"tools":[{"description":"Return the text unchanged","name":"echo","parameters":{"properties":{"text":{"type":"string"}},"required":["text"],"type":"object"}},{"description":"Add two integers","name":"add","parameters":{"properties":{"a":{"type":"integer"},"b":{"type":"integer"}},"required":["a","b"],"type":"object"},"requires_approval":true}]},"input":"Echo both report sections, then add 2 and 3.","run_id":"approval","seq":0,"tenant":"acme","type":"run_started","v":1}');
INSERT INTO public.hawser_agents_entries VALUES (1, 'acme', 'approval', '{"attempt":0,"model":"claude-haiku-4-5","seq":1,"type":"model_called","v":1}');
INSERT INTO public.hawser_agents_entries VALUES (2, 'acme', 'approval', '{"effect":1,"response":{"content":[{"provider":"anthropic","type":"opaque","value":{"signature":"sig-first","thinking":"Echo the first section now.","type":"thinking"}},{"arguments":{"text":"First section. Revenue grew in every region this quarter, led by strong subscription renewals in the north and a recovering retail channel in the south. Costs stayed flat because the new warehouse contract offset higher freight prices, and the team closed the quarter with a small operating surplus."},"id":"echo_first","name":"echo","type":"tool_call"}],"usage":{"estimated":true,"input_tokens":142,"output_tokens":181}},"seq":2,"type":"model_responded","v":1}');
INSERT INTO public.hawser_agents_entries VALUES (3, 'acme', 'approval', '{"call_id":"echo_first","seq":3,"tool":"echo","type":"tool_called","v":1}');
INSERT INTO public.hawser_agents_entries VALUES (4, 'acme', 'approval', '{"effect":3,"output":{"text":"First section. Revenue grew in every region this quarter, led by strong subscription renewals in the north and a recovering retail channel in the south. Costs stayed flat because the new warehouse contract offset higher freight prices, and the team closed the quarter with a small operating surplus."},"seq":4,"type":"tool_returned","v":1}');
INSERT INTO public.hawser_agents_entries VALUES (5, 'acme', 'approval', '{"dropped":0,"seq":5,"type":"history_trimmed","v":1}');
INSERT INTO public.hawser_agents_entries VALUES (6, 'acme', 'approval', '{"attempt":0,"model":"claude-haiku-4-5","seq":6,"type":"model_called","v":1}');
INSERT INTO public.hawser_agents_entries VALUES (7, 'acme', 'approval', '{"effect":6,"response":{"content":[{"provider":"anthropic","type":"opaque","value":{"signature":"sig-second","thinking":"The first section came back unchanged, so the echo tool works as described. The second section is the remaining part of the report. It covers hiring, the product roadmap, customer support and the board request about cloud spending. I will pass it to the echo tool exactly as written, without shortening or rephrasing any sentence, and then add the two numbers.","type":"thinking"}},{"arguments":{"text":"Second section. Hiring slowed to replace departures only, while the product roadmap moved the reporting dashboard ahead of the mobile release. Customer support response times improved after the queue changes, and the board asked for a fuller forecast of next year''s cloud spending before the budget review."},"id":"echo_second","name":"echo","type":"tool_call"}],"usage":{"estimated":true,"input_tokens":397,"output_tokens":295}},"seq":7,"type":"model_responded","v":1}');
INSERT INTO public.hawser_agents_entries VALUES (8, 'acme', 'approval', '{"call_id":"echo_second","seq":8,"tool":"echo","type":"tool_called","v":1}');
INSERT INTO public.hawser_agents_entries VALUES (9, 'acme', 'approval', '{"effect":8,"output":{"text":"Second section. Hiring slowed to replace departures only, while the product roadmap moved the reporting dashboard ahead of the mobile release. Customer support response times improved after the queue changes, and the board asked for a fuller forecast of next year''s cloud spending before the budget review."},"seq":9,"type":"tool_returned","v":1}');
INSERT INTO public.hawser_agents_entries VALUES (10, 'acme', 'approval', '{"dropped":2,"from_seq":2,"seq":10,"to_seq":4,"type":"history_trimmed","v":1}');
INSERT INTO public.hawser_agents_entries VALUES (11, 'acme', 'approval', '{"attempt":0,"model":"claude-haiku-4-5","seq":11,"type":"model_called","v":1}');
INSERT INTO public.hawser_agents_entries VALUES (12, 'acme', 'approval', '{"effect":11,"response":{"content":[{"arguments":{"a":2,"b":3},"id":"call_add","name":"add","type":"tool_call"}],"usage":{"estimated":true,"input_tokens":403,"output_tokens":36}},"seq":12,"type":"model_responded","v":1}');
INSERT INTO public.hawser_agents_entries VALUES (13, 'acme', 'approval', '{"call_id":"call_add","seq":13,"tool":"add","type":"approval_requested","v":1}');


--
-- Data for Name: hawser_agents_runs; Type: TABLE DATA; Schema: public; Owner: -
--

INSERT INTO public.hawser_agents_runs VALUES ('acme', 'trim', 13, 1, 1, true, NULL, NULL, '2026-12-21 06:02:59.558+00', '2026-12-21 06:02:59.558+00');
INSERT INTO public.hawser_agents_runs VALUES ('acme', 'approval', 14, 1, 1, false, NULL, NULL, '2026-12-21 06:02:59.562+00', NULL);


--
-- Data for Name: hawser_agents_schema; Type: TABLE DATA; Schema: public; Owner: -
--

INSERT INTO public.hawser_agents_schema VALUES (true, 2);


--
-- Data for Name: hawser_agents_tenants; Type: TABLE DATA; Schema: public; Owner: -
--

INSERT INTO public.hawser_agents_tenants VALUES ('acme', 1);


--
-- Name: hawser_agents_entries hawser_agents_entries_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.hawser_agents_entries
    ADD CONSTRAINT hawser_agents_entries_pkey PRIMARY KEY (tenant, run_id, seq);


--
-- Name: hawser_agents_runs hawser_agents_runs_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.hawser_agents_runs
    ADD CONSTRAINT hawser_agents_runs_pkey PRIMARY KEY (tenant, run_id);


--
-- Name: hawser_agents_schema hawser_agents_schema_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.hawser_agents_schema
    ADD CONSTRAINT hawser_agents_schema_pkey PRIMARY KEY (id);


--
-- Name: hawser_agents_tenants hawser_agents_tenants_pkey; Type: CONSTRAINT; Schema: public; Owner: -
--

ALTER TABLE ONLY public.hawser_agents_tenants
    ADD CONSTRAINT hawser_agents_tenants_pkey PRIMARY KEY (tenant);


--
-- Name: hawser_agents_runs_children; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX hawser_agents_runs_children ON public.hawser_agents_runs USING btree (tenant, parent_run_id) WHERE (parent_run_id IS NOT NULL);


--
-- Name: hawser_agents_runs_closed_roots; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX hawser_agents_runs_closed_roots ON public.hawser_agents_runs USING btree (tenant, closed_at, run_id) WHERE ((parent_run_id IS NULL) AND (closed_at IS NOT NULL));


--
-- Name: hawser_agents_runs_open; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX hawser_agents_runs_open ON public.hawser_agents_runs USING btree (tenant, run_id) WHERE (NOT closed);


--
-- Name: hawser_agents_runs_roots; Type: INDEX; Schema: public; Owner: -
--

CREATE INDEX hawser_agents_runs_roots ON public.hawser_agents_runs USING btree (tenant, run_id) WHERE (parent_run_id IS NULL);


--
-- PostgreSQL database dump complete
--


