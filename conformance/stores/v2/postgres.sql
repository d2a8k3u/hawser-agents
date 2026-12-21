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

INSERT INTO public.hawser_agents_entries VALUES (0, 'fixture', 'tree-completed', '{"agent":{"as_tools":[{"agent":"child","description":"Ask the child","name":"child","parameters":{"additionalProperties":false,"properties":{"input":{"type":"string"}},"required":["input"],"type":"object"}}],"instructions":"You are the parent.","model":"gpt-5.5","name":"parent","permissions":{"allow":[{"tool":"child"}],"deny":[]},"runtime":{"budgets":{"model_calls":50,"steps":25,"tool_calls_per_tool":20},"chain":[{"context_window":1050000,"max_output_tokens":8192,"model":"gpt-5.5","provider":"openai","reasoning_effort":"none"}],"retry":{"base_ms":500,"cap_ms":30000,"max_retries":3},"trim_margin_pct":15},"tools":[]},"agents":{"child":{"instructions":"You are the child.","model":"gpt-5.5","name":"child","runtime":{"budgets":{"model_calls":50,"steps":25,"tool_calls_per_tool":20},"chain":[{"context_window":1050000,"max_output_tokens":8192,"model":"gpt-5.5","provider":"openai","reasoning_effort":"none"}],"retry":{"base_ms":500,"cap_ms":30000,"max_retries":3},"trim_margin_pct":15},"tools":[{"description":"","name":"get_weather","parameters":{"additionalProperties":false,"properties":{"city":{"type":"string"}},"required":["city"],"type":"object"},"requires_approval":false},{"description":"","name":"send_report","parameters":{"additionalProperties":false,"properties":{"summary":{"type":"string"}},"required":["summary"],"type":"object"},"requires_approval":true}]}},"input":"Ask the child for the weather.","run_id":"tree-completed","seq":0,"tenant":"fixture","type":"run_started","v":2}');
INSERT INTO public.hawser_agents_entries VALUES (1, 'fixture', 'tree-completed', '{"attempt":0,"model":"gpt-5.5","seq":1,"type":"model_called","v":2}');
INSERT INTO public.hawser_agents_entries VALUES (2, 'fixture', 'tree-completed', '{"effect":1,"response":{"content":[{"arguments":{"input":"What is the weather in Oslo?"},"id":"call_child","name":"child","type":"tool_call"}],"stop":"end","usage":{"input_tokens":10,"output_tokens":5}},"seq":2,"type":"model_responded","v":2}');
INSERT INTO public.hawser_agents_entries VALUES (3, 'fixture', 'tree-completed', '{"agent":"child","call_id":"call_child","effect":3,"mode":"tool","run_id":"c-cf9ded52e7c4ab03a78fdc0dedeee168","seq":3,"type":"child_started","v":2}');
INSERT INTO public.hawser_agents_entries VALUES (0, 'fixture', 'c-cf9ded52e7c4ab03a78fdc0dedeee168', '{"agent":{"instructions":"You are the child.","model":"gpt-5.5","name":"child","runtime":{"budgets":{"model_calls":50,"steps":25,"tool_calls_per_tool":20},"chain":[{"context_window":1050000,"max_output_tokens":8192,"model":"gpt-5.5","provider":"openai","reasoning_effort":"none"}],"retry":{"base_ms":500,"cap_ms":30000,"max_retries":3},"trim_margin_pct":15},"tools":[{"description":"","name":"get_weather","parameters":{"additionalProperties":false,"properties":{"city":{"type":"string"}},"required":["city"],"type":"object"},"requires_approval":false},{"description":"","name":"send_report","parameters":{"additionalProperties":false,"properties":{"summary":{"type":"string"}},"required":["summary"],"type":"object"},"requires_approval":true}]},"agents":{},"input":"What is the weather in Oslo?","lineage":{"budget":{"model_calls":49,"steps":24,"tool_calls_per_tool":20},"depth":1,"effect":3,"hops":0,"parent":"tree-completed"},"run_id":"c-cf9ded52e7c4ab03a78fdc0dedeee168","seq":0,"tenant":"fixture","type":"run_started","v":2}');
INSERT INTO public.hawser_agents_entries VALUES (1, 'fixture', 'c-cf9ded52e7c4ab03a78fdc0dedeee168', '{"attempt":0,"model":"gpt-5.5","seq":1,"type":"model_called","v":2}');
INSERT INTO public.hawser_agents_entries VALUES (2, 'fixture', 'c-cf9ded52e7c4ab03a78fdc0dedeee168', '{"effect":1,"response":{"content":[{"arguments":{"city":"Oslo"},"id":"call_weather","name":"get_weather","type":"tool_call"}],"stop":"end","usage":{"input_tokens":10,"output_tokens":5}},"seq":2,"type":"model_responded","v":2}');
INSERT INTO public.hawser_agents_entries VALUES (3, 'fixture', 'c-cf9ded52e7c4ab03a78fdc0dedeee168', '{"call_id":"call_weather","seq":3,"tool":"get_weather","type":"tool_called","v":2}');
INSERT INTO public.hawser_agents_entries VALUES (4, 'fixture', 'c-cf9ded52e7c4ab03a78fdc0dedeee168', '{"effect":3,"output":"18 celsius in Oslo","seq":4,"type":"tool_returned","v":2}');
INSERT INTO public.hawser_agents_entries VALUES (5, 'fixture', 'c-cf9ded52e7c4ab03a78fdc0dedeee168', '{"attempt":0,"model":"gpt-5.5","seq":5,"type":"model_called","v":2}');
INSERT INTO public.hawser_agents_entries VALUES (6, 'fixture', 'c-cf9ded52e7c4ab03a78fdc0dedeee168', '{"effect":5,"response":{"content":[{"text":"18 celsius in Oslo.","type":"text"}],"stop":"end","usage":{"input_tokens":10,"output_tokens":5}},"seq":6,"type":"model_responded","v":2}');
INSERT INTO public.hawser_agents_entries VALUES (7, 'fixture', 'c-cf9ded52e7c4ab03a78fdc0dedeee168', '{"output":"18 celsius in Oslo.","seq":7,"type":"run_completed","v":2}');
INSERT INTO public.hawser_agents_entries VALUES (4, 'fixture', 'tree-completed', '{"effect":3,"output":"18 celsius in Oslo.","seq":4,"spent":{"model_calls":2,"steps":2,"tokens":30},"status":"completed","type":"child_returned","v":2}');
INSERT INTO public.hawser_agents_entries VALUES (5, 'fixture', 'tree-completed', '{"attempt":0,"model":"gpt-5.5","seq":5,"type":"model_called","v":2}');
INSERT INTO public.hawser_agents_entries VALUES (6, 'fixture', 'tree-completed', '{"effect":5,"response":{"content":[{"text":"The child says it is 18 celsius in Oslo.","type":"text"}],"stop":"end","usage":{"input_tokens":10,"output_tokens":5}},"seq":6,"type":"model_responded","v":2}');
INSERT INTO public.hawser_agents_entries VALUES (7, 'fixture', 'tree-completed', '{"output":"The child says it is 18 celsius in Oslo.","seq":7,"type":"run_completed","v":2}');
INSERT INTO public.hawser_agents_entries VALUES (0, 'fixture', 'tree-suspended', '{"agent":{"as_tools":[{"agent":"child","description":"Ask the child","name":"child","parameters":{"additionalProperties":false,"properties":{"input":{"type":"string"}},"required":["input"],"type":"object"}}],"instructions":"You are the parent.","model":"gpt-5.5","name":"parent","permissions":{"allow":[{"tool":"child"}],"deny":[]},"runtime":{"budgets":{"model_calls":50,"steps":25,"tool_calls_per_tool":20},"chain":[{"context_window":1050000,"max_output_tokens":8192,"model":"gpt-5.5","provider":"openai","reasoning_effort":"none"}],"retry":{"base_ms":500,"cap_ms":30000,"max_retries":3},"trim_margin_pct":15},"tools":[]},"agents":{"child":{"instructions":"You are the child.","model":"gpt-5.5","name":"child","runtime":{"budgets":{"model_calls":50,"steps":25,"tool_calls_per_tool":20},"chain":[{"context_window":1050000,"max_output_tokens":8192,"model":"gpt-5.5","provider":"openai","reasoning_effort":"none"}],"retry":{"base_ms":500,"cap_ms":30000,"max_retries":3},"trim_margin_pct":15},"tools":[{"description":"","name":"get_weather","parameters":{"additionalProperties":false,"properties":{"city":{"type":"string"}},"required":["city"],"type":"object"},"requires_approval":false},{"description":"","name":"send_report","parameters":{"additionalProperties":false,"properties":{"summary":{"type":"string"}},"required":["summary"],"type":"object"},"requires_approval":true}]}},"input":"Have the child send the report.","run_id":"tree-suspended","seq":0,"tenant":"fixture","type":"run_started","v":2}');
INSERT INTO public.hawser_agents_entries VALUES (1, 'fixture', 'tree-suspended', '{"attempt":0,"model":"gpt-5.5","seq":1,"type":"model_called","v":2}');
INSERT INTO public.hawser_agents_entries VALUES (2, 'fixture', 'tree-suspended', '{"effect":1,"response":{"content":[{"arguments":{"input":"Send the weather report."},"id":"call_child","name":"child","type":"tool_call"}],"stop":"end","usage":{"input_tokens":10,"output_tokens":5}},"seq":2,"type":"model_responded","v":2}');
INSERT INTO public.hawser_agents_entries VALUES (3, 'fixture', 'tree-suspended', '{"agent":"child","call_id":"call_child","effect":3,"mode":"tool","run_id":"c-7b5f7c3e3ed0344abf3fdcc4ef79b754","seq":3,"type":"child_started","v":2}');
INSERT INTO public.hawser_agents_entries VALUES (0, 'fixture', 'c-7b5f7c3e3ed0344abf3fdcc4ef79b754', '{"agent":{"instructions":"You are the child.","model":"gpt-5.5","name":"child","runtime":{"budgets":{"model_calls":50,"steps":25,"tool_calls_per_tool":20},"chain":[{"context_window":1050000,"max_output_tokens":8192,"model":"gpt-5.5","provider":"openai","reasoning_effort":"none"}],"retry":{"base_ms":500,"cap_ms":30000,"max_retries":3},"trim_margin_pct":15},"tools":[{"description":"","name":"get_weather","parameters":{"additionalProperties":false,"properties":{"city":{"type":"string"}},"required":["city"],"type":"object"},"requires_approval":false},{"description":"","name":"send_report","parameters":{"additionalProperties":false,"properties":{"summary":{"type":"string"}},"required":["summary"],"type":"object"},"requires_approval":true}]},"agents":{},"input":"Send the weather report.","lineage":{"budget":{"model_calls":49,"steps":24,"tool_calls_per_tool":20},"depth":1,"effect":3,"hops":0,"parent":"tree-suspended"},"run_id":"c-7b5f7c3e3ed0344abf3fdcc4ef79b754","seq":0,"tenant":"fixture","type":"run_started","v":2}');
INSERT INTO public.hawser_agents_entries VALUES (1, 'fixture', 'c-7b5f7c3e3ed0344abf3fdcc4ef79b754', '{"attempt":0,"model":"gpt-5.5","seq":1,"type":"model_called","v":2}');
INSERT INTO public.hawser_agents_entries VALUES (2, 'fixture', 'c-7b5f7c3e3ed0344abf3fdcc4ef79b754', '{"effect":1,"response":{"content":[{"arguments":{"summary":"sunny"},"id":"call_report","name":"send_report","type":"tool_call"}],"stop":"end","usage":{"input_tokens":10,"output_tokens":5}},"seq":2,"type":"model_responded","v":2}');
INSERT INTO public.hawser_agents_entries VALUES (3, 'fixture', 'c-7b5f7c3e3ed0344abf3fdcc4ef79b754', '{"call_id":"call_report","seq":3,"tool":"send_report","type":"approval_requested","v":2}');
INSERT INTO public.hawser_agents_entries VALUES (4, 'fixture', 'tree-suspended', '{"approvals":[{"call_id":"call_report","run_id":"c-7b5f7c3e3ed0344abf3fdcc4ef79b754"}],"effect":3,"seq":4,"type":"child_suspended","v":2}');


--
-- Data for Name: hawser_agents_runs; Type: TABLE DATA; Schema: public; Owner: -
--

INSERT INTO public.hawser_agents_runs VALUES ('fixture', 'c-cf9ded52e7c4ab03a78fdc0dedeee168', 8, 1, 2, true, 'tree-completed', 3, '2026-12-20 20:35:03.184+00', '2026-12-20 20:35:03.193+00');
INSERT INTO public.hawser_agents_runs VALUES ('fixture', 'tree-completed', 8, 1, 2, true, NULL, NULL, '2026-12-20 20:35:03.166+00', '2026-12-20 20:35:03.199+00');
INSERT INTO public.hawser_agents_runs VALUES ('fixture', 'c-7b5f7c3e3ed0344abf3fdcc4ef79b754', 4, 1, 2, false, 'tree-suspended', 3, '2026-12-20 20:35:03.229+00', NULL);
INSERT INTO public.hawser_agents_runs VALUES ('fixture', 'tree-suspended', 5, 1, 2, false, NULL, NULL, '2026-12-20 20:35:03.213+00', NULL);


--
-- Data for Name: hawser_agents_schema; Type: TABLE DATA; Schema: public; Owner: -
--

INSERT INTO public.hawser_agents_schema VALUES (true, 2);


--
-- Data for Name: hawser_agents_tenants; Type: TABLE DATA; Schema: public; Owner: -
--

INSERT INTO public.hawser_agents_tenants VALUES ('fixture', 2);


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


