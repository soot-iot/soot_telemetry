defmodule SootTelemetry.Plug.IngestTest do
  use ExUnit.Case, async: false

  import ExUnit.CaptureLog
  import Plug.Conn
  import Plug.Test
  import SootTelemetry.Test.Ingest

  alias Arrow.Type
  alias SootTelemetry.{IngestSession, Plug.Ingest, RateLimiter, Registry, StreamRow}
  alias SootTelemetry.Test.{ArrowBody, Factories, RecordingWriter}
  alias SootTelemetry.Test.Fixtures.{AmbientA, Vibration}

  setup do
    Factories.reset!()
    RecordingWriter.install()
    {:ok, %{schema: schema, stream: stream}} = Registry.register(Vibration)
    {:ok, schema: schema, stream: stream, device: device()}
  end

  defp upload(ctx, range, opts \\ []) do
    post(ctx.device, :vibration, ArrowBody.vibration(range), headers(ctx.schema, range), opts)
  end

  defp session(ctx, device \\ nil) do
    device = device || ctx.device

    case IngestSession.for_device_stream(device.id, ctx.stream.id, authorize?: false) do
      {:ok, session} -> session
      _ -> nil
    end
  end

  defp written_sequences do
    Enum.map(RecordingWriter.batches(), fn batch ->
      {:ok, %{batches: batches, schema: schema}} = Arrow.Ipc.Stream.decode(batch.body)
      index = Enum.find_index(schema.fields, &(&1.name == "sequence"))
      Enum.flat_map(batches, &Arrow.Array.to_list(Enum.at(&1.columns, index)))
    end)
  end

  describe "an accepted batch" do
    test "204, handed to the writer with the device's identity", ctx do
      body = ArrowBody.vibration(1..3)
      before = DateTime.utc_now()
      conn = post(ctx.device, :vibration, body, headers(ctx.schema, 1..3))

      assert conn.status == 204
      assert conn.resp_body == ""

      assert [batch] = RecordingWriter.batches()
      assert batch.body == body
      assert batch.stream == :vibration
      assert batch.fingerprint == ctx.schema.fingerprint
      assert batch.descriptor == ctx.schema.descriptor
      assert {batch.sequence_start, batch.sequence_end} == {1, 3}
      assert batch.device_id == ctx.device.id
      assert batch.tenant_id == ctx.device.tenant_id
      assert DateTime.compare(batch.received_at, before) != :lt
    end

    test "the ingest session records it under the device", ctx do
      assert upload(ctx, 1..3).status == 204
      assert upload(ctx, 4..9).status == 204

      session = session(ctx)
      assert session.device_id == ctx.device.id
      assert session.tenant_id == ctx.device.tenant_id
      assert session.stream_name == :vibration
      assert session.batch_count == 2

      assert session.byte_count ==
               byte_size(ArrowBody.vibration(1..3)) + byte_size(ArrowBody.vibration(4..9))

      assert session.sequence_high_water == 9
      assert session.last_sequence_start == 4
      assert session.claim_token == nil
      assert session.last_batch_at != nil
    end

    test "a first batch may start at any sequence number, including 0", ctx do
      assert upload(ctx, 0..2).status == 204
      assert session(ctx).sequence_high_water == 2

      other = %{ctx | device: device()}
      assert upload(other, 500..501).status == 204
    end

    test "sequence numbers may skip ahead between batches", ctx do
      assert upload(ctx, 1..3).status == 204
      assert upload(ctx, 10..12).status == 204
      assert written_sequences() == [[1, 2, 3], [10, 11, 12]]
    end
  end

  describe "mounting" do
    test "a stream_name path parameter names the stream", ctx do
      conn =
        conn(:post, "/ingest/vibration", ArrowBody.vibration(1..3))
        |> Map.put(:path_params, %{"stream_name" => "vibration"})
        |> assign(:soot_core_device, ctx.device)
        |> then(
          &Enum.reduce(headers(ctx.schema, 1..3), &1, fn {k, v}, c -> put_req_header(c, k, v) end)
        )
        |> Ingest.call(Ingest.init([]))

      assert conn.status == 204
    end

    test "mounted at a fixed path, x-stream alone names the stream", ctx do
      call = fn headers ->
        conn(:post, "/", ArrowBody.vibration(1..3))
        |> assign(:soot_core_device, ctx.device)
        |> then(&Enum.reduce(headers, &1, fn {k, v}, c -> put_req_header(c, k, v) end))
        |> Ingest.call(Ingest.init([]))
      end

      conn = call.(put_header(headers(ctx.schema, 1..3), "x-stream", nil))
      assert conn.status == 400
      assert error(conn)["error"] == "missing_stream_name"

      assert call.(headers(ctx.schema, 1..3)).status == 204
    end

    test "non-POST → 405", ctx do
      conn =
        conn(:get, "/vibration")
        |> assign(:soot_core_device, ctx.device)
        |> Ingest.call(Ingest.init([]))

      assert conn.status == 405
    end
  end

  describe "who is writing" do
    test "nothing authenticated → 401 device_required", ctx do
      conn = post(nil, :vibration, ArrowBody.vibration(1..3), headers(ctx.schema, 1..3))
      assert conn.status == 401
      assert error(conn)["error"] == "device_required"
      assert RecordingWriter.batches() == []
    end

    test "any map with :id and :tenant_id under :device_assign is a device", ctx do
      device = device()

      conn =
        conn(:post, "/vibration", ArrowBody.vibration(1..3))
        |> assign(:current_device, device)
        |> then(
          &Enum.reduce(headers(ctx.schema, 1..3), &1, fn {k, v}, c -> put_req_header(c, k, v) end)
        )
        |> Ingest.call(Ingest.init(device_assign: :current_device))

      assert conn.status == 204
      assert [%{device_id: id}] = RecordingWriter.batches()
      assert id == device.id
    end

    test "with a custom :device_assign the default assign is not consulted", ctx do
      conn =
        post(ctx.device, :vibration, ArrowBody.vibration(1..3), headers(ctx.schema, 1..3),
          device_assign: :current_device
        )

      assert conn.status == 401
    end

    test "a value that does not meet the contract is a logged 500", ctx do
      log =
        capture_log(fn ->
          conn =
            post(
              %{name: "no id"},
              :vibration,
              ArrowBody.vibration(1..3),
              headers(ctx.schema, 1..3)
            )

          assert conn.status == 500
        end)

      assert log =~ "SootTelemetry.Ingest.Device contract"
      assert RecordingWriter.batches() == []
    end

    test "a device that is not operational → 403", ctx do
      for state <- [:bootstrapped, :quarantined, :retired, :unprovisioned] do
        device = device(state: state)
        conn = post(device, :vibration, ArrowBody.vibration(1..3), headers(ctx.schema, 1..3))
        assert conn.status == 403
        assert %{"error" => "device_not_operational", "state" => reported} = error(conn)
        assert reported == Atom.to_string(state)
      end

      assert RecordingWriter.batches() == []

      assert post(
               device(state: :operational),
               :vibration,
               ArrowBody.vibration(1..3),
               headers(ctx.schema, 1..3)
             ).status == 204
    end

    test "a device quarantined and released again uploads again", ctx do
      on_exit(fn ->
        for table <- [SootCore.Device, SootCore.Tenant], :ets.whereis(table) != :undefined do
          :ets.delete_all_objects(table)
        end
      end)

      tenant = Ash.Seed.seed!(SootCore.Tenant, %{slug: "acme", name: "Acme", status: :active})
      certificate_id = Ash.UUID.generate()

      enrolled =
        Ash.Seed.seed!(SootCore.Device, %{
          tenant_id: tenant.id,
          serial: "SN-ENROLLED",
          state: :operational,
          operational_certificate_id: certificate_id
        })

      # No assigned device: the plug resolves the certificate to the
      # `SootCore.Device` row itself, as behind `AshPki.Plug.MTLS`.
      upload = fn range ->
        actor = %AshPki.Plug.MTLS.Actor{
          certificate_id: certificate_id,
          issuer_id: nil,
          subject_dn: "/O=#{tenant.id}/CN=#{enrolled.id}",
          serial: "1",
          fingerprint: "deadbeef",
          san: [],
          pem: "",
          raw_cert: nil
        }

        conn(:post, "/vibration", ArrowBody.vibration(range))
        |> assign(:ash_pki_actor, actor)
        |> then(
          &Enum.reduce(headers(ctx.schema, range), &1, fn {k, v}, c ->
            put_req_header(c, k, v)
          end)
        )
        |> Ingest.call(Ingest.init([]))
      end

      admin = SootCore.Actors.admin(tenant.id)

      assert upload.(1..3).status == 204

      {:ok, quarantined} = SootCore.Device.quarantine(enrolled, actor: admin)
      refused = upload.(4..6)
      assert refused.status == 403
      assert %{"error" => "device_not_operational", "state" => "quarantined"} = error(refused)

      assert {:ok, %{state: :operational}} =
               SootCore.Device.unquarantine(quarantined, actor: admin)

      assert upload.(4..6).status == 204
      assert written_sequences() == [[1, 2, 3], [4, 5, 6]]
    end

    test "the device's identity, not the certificate's, keys the session", ctx do
      # The same device after a certificate renewal is still the same
      # `id`; its high-water mark carries over.
      assert upload(ctx, 1..3).status == 204

      renewed = %{
        ctx
        | device: Map.put(ctx.device, :operational_certificate_id, Ash.UUID.generate())
      }

      conn = upload(renewed, 2..4)
      assert conn.status == 409
      assert error(conn)["seen_high_water"] == 3
    end
  end

  describe "tenant_scope" do
    test "a per-tenant stream refuses a device without a tenant", ctx do
      device = device(tenant_id: nil)
      conn = post(device, :vibration, ArrowBody.vibration(1..3), headers(ctx.schema, 1..3))

      assert conn.status == 403
      assert error(conn)["error"] == "tenant_required"
      assert RecordingWriter.batches() == []
      assert session(ctx, device) == nil
    end

    test "a shared stream accepts a device without a tenant", _ctx do
      {:ok, %{schema: schema}} = Registry.register(AmbientA)
      device = device(tenant_id: nil)

      body =
        ArrowBody.encode([
          {"ts", ArrowBody.ts_type(), [ArrowBody.ts()], nullable: false},
          {"temperature", Type.float32(), [21.5]}
        ])

      conn = post(device, :ambient_a, body, headers(schema, 1..1, :ambient_a))
      assert conn.status == 204
      assert [%{tenant_id: nil, device_id: id}] = RecordingWriter.batches()
      assert id == device.id
    end

    test "the tenant rate limit applies to per-tenant streams only", ctx do
      opts = [tenant_stream: %{capacity: 1.0, refill_per_second: 0.0}]
      tenant = Ash.UUID.generate()
      one = %{ctx | device: device(tenant_id: tenant)}
      two = %{ctx | device: device(tenant_id: tenant)}

      assert upload(one, 1..3, opts).status == 204
      assert upload(two, 1..3, opts).status == 429

      {:ok, %{schema: schema}} = Registry.register(AmbientA)

      body =
        ArrowBody.encode([
          {"ts", ArrowBody.ts_type(), [ArrowBody.ts()], nullable: false},
          {"temperature", Type.float32(), [21.5]}
        ])

      for device <- [one.device, two.device] do
        assert post(device, :ambient_a, body, headers(schema, 1..1, :ambient_a), opts).status ==
                 204
      end
    end
  end

  describe "stream and headers" do
    test "unknown stream → 404", ctx do
      headers = headers(ctx.schema, 1..3, "no_such_stream")
      conn = post(ctx.device, :no_such_stream, ArrowBody.vibration(1..3), headers)

      assert conn.status == 404
      assert error(conn)["error"] == "unknown_stream"
    end

    test "x-stream that disagrees with the path → 400 stream_mismatch", ctx do
      headers = put_header(headers(ctx.schema, 1..3), "x-stream", "power")
      conn = post(ctx.device, :vibration, ArrowBody.vibration(1..3), headers)

      assert conn.status == 400

      assert %{"error" => "stream_mismatch", "path" => "vibration", "header" => "power"} =
               error(conn)
    end

    test "missing x-stream → 400 when the path names the stream", ctx do
      headers = put_header(headers(ctx.schema, 1..3), "x-stream", nil)
      conn = post(ctx.device, :vibration, ArrowBody.vibration(1..3), headers)

      assert conn.status == 400
      assert %{"error" => "missing_header", "header" => "x-stream"} = error(conn)
    end

    test "missing fingerprint header → 400", ctx do
      headers = put_header(headers(ctx.schema, 1..3), "x-schema-fingerprint", nil)
      conn = post(ctx.device, :vibration, ArrowBody.vibration(1..3), headers)

      assert conn.status == 400
      assert error(conn)["error"] == "missing_fingerprint"
    end

    test "fingerprint mismatch → 409 with hint", ctx do
      wrong = "00" <> String.slice(ctx.schema.fingerprint, 2..-1//1)
      headers = put_header(headers(ctx.schema, 1..3), "x-schema-fingerprint", wrong)
      conn = post(ctx.device, :vibration, ArrowBody.vibration(1..3), headers)

      assert conn.status == 409
      body = error(conn)
      assert body["error"] == "fingerprint_mismatch"
      assert body["expected"] == ctx.schema.fingerprint
      assert is_binary(body["hint"])
    end

    test "missing, malformed or inverted sequence headers → 400", ctx do
      base = headers(ctx.schema, 1..3)
      body = ArrowBody.vibration(1..3)

      conn = post(ctx.device, :vibration, body, put_header(base, "x-sequence-start", nil))
      assert {conn.status, error(conn)["error"]} == {400, "missing_header"}

      for bad <- ["abc", "-1", "1.5", "99999999999999999999999"] do
        conn = post(ctx.device, :vibration, body, put_header(base, "x-sequence-end", bad))
        assert {conn.status, error(conn)["error"]} == {400, "invalid_header"}
      end

      conn = post(ctx.device, :vibration, body, headers(ctx.schema, 100..50//-1))
      assert {conn.status, error(conn)["error"]} == {400, "sequence_end_before_start"}
      assert RecordingWriter.batches() == []
    end

    test "paused stream → 423, retired stream → 423 with status retired", ctx do
      {:ok, paused} = StreamRow.pause(ctx.stream, authorize?: false)
      conn = upload(ctx, 1..3)
      assert conn.status == 423
      assert %{"error" => "stream_unavailable", "status" => "paused"} = error(conn)

      {:ok, _} = StreamRow.retire(paused, authorize?: false)
      conn = upload(ctx, 1..3)
      assert conn.status == 423
      assert error(conn)["status"] == "retired"
    end

    test "after a schema change only the new fingerprint is accepted", ctx do
      assert upload(ctx, 1..3).status == 204

      defmodule VibrationV2 do
        use SootTelemetry.Stream.Definition

        telemetry_stream do
          name :vibration

          fields do
            field :ts, :timestamp_us, required: true
            field :tenant_id, :string, server_set: true, required: true
            field :axis_x, :float32
            field :sequence, :uint64, monotonic: true
          end

          clickhouse do
            order_by([:tenant_id, :ts])
          end
        end
      end

      {:ok, %{schema: v2}} = Registry.register(VibrationV2)

      conn = upload(ctx, 4..6)
      assert conn.status == 409
      assert %{"error" => "fingerprint_mismatch", "expected" => expected} = error(conn)
      assert expected == v2.fingerprint

      body =
        ArrowBody.vibration_columns(4..6)
        |> ArrowBody.drop_column("axis_y")
        |> ArrowBody.drop_column("axis_z")
        |> ArrowBody.encode()

      assert post(ctx.device, :vibration, body, headers(v2, 4..6)).status == 204

      # The sequence carries over the schema change.
      assert session(ctx).sequence_high_water == 6
    end

    test "a current schema that was retired → 500 no_active_schema", ctx do
      {:ok, _} = SootTelemetry.Schema.retire(ctx.schema, authorize?: false)
      conn = upload(ctx, 1..3)
      assert conn.status == 500
      assert error(conn)["error"] == "no_active_schema"
    end

    test "stream pointing at a missing schema → 500 no_active_schema", ctx do
      {:ok, _} =
        Ash.update(ctx.stream, %{current_schema_id: Ash.UUID.generate()},
          action: :update,
          authorize?: false
        )

      conn = upload(ctx, 1..3)
      assert conn.status == 500
      assert error(conn)["error"] == "no_active_schema"
    end
  end

  describe "rate limits and size" do
    test "rate-limited → 429 with retry-after header", ctx do
      RateLimiter.reset_all()
      opts = [device_stream: %{capacity: 1.0, refill_per_second: 0.0}]

      assert upload(ctx, 1..3, opts).status == 204

      conn = upload(ctx, 4..6, opts)
      assert conn.status == 429
      assert error(conn)["error"] == "rate_limited"
      assert get_resp_header(conn, "retry-after") == ["3600"]
    end

    test "body exceeding max_body_bytes → 413", ctx do
      conn = upload(ctx, 1..3, max_body_bytes: 64)
      assert conn.status == 413
      assert error(conn)["error"] == "body_too_large"
    end

    test ":max_rows bounds the rows of a body", ctx do
      conn = upload(ctx, 1..20, max_rows: 10)
      assert conn.status == 400
      assert %{"error" => "invalid_body", "code" => "invalid_arrow"} = error(conn)
    end
  end

  describe "the body is checked before anything is written" do
    defp refused(ctx, body, range \\ 1..3) do
      conn = post(ctx.device, :vibration, body, headers(ctx.schema, range))
      assert conn.status == 400
      assert RecordingWriter.batches() == []
      assert session(ctx) == nil
      body = error(conn)
      assert body["error"] == "invalid_body"
      body
    end

    test "a body that is not Arrow → 400 with the decoder's reason", ctx do
      for body <- ["", "definitely not an arrow stream", :crypto.strong_rand_bytes(300)] do
        assert %{"code" => "invalid_arrow", "reason" => reason} = refused(ctx, body)
        assert is_binary(reason)
      end
    end

    test "a server_set column sent by the device → 400", ctx do
      columns =
        ArrowBody.vibration_columns(1..3) ++
          [{"tenant_id", Type.utf8(), ["evil", "evil", "evil"]}]

      assert %{"code" => "server_set_column", "column" => "tenant_id"} =
               refused(ctx, ArrowBody.encode(columns))

      columns = ArrowBody.vibration_columns(1..3) ++ [{"device_id", Type.utf8(), ["x", "x", "x"]}]

      assert %{"code" => "server_set_column", "column" => "device_id"} =
               refused(ctx, ArrowBody.encode(columns))
    end

    test "a missing or null required column → 400", ctx do
      columns = ArrowBody.vibration_columns(1..3) |> ArrowBody.drop_column("ts")

      assert %{"code" => "missing_column", "column" => "ts"} =
               refused(ctx, ArrowBody.encode(columns))

      columns =
        ArrowBody.vibration_columns(1..3)
        |> ArrowBody.put_column({"ts", ArrowBody.ts_type(), [1, nil, 3]})

      assert %{"code" => "null_in_required_column", "column" => "ts"} =
               refused(ctx, ArrowBody.encode(columns))
    end

    test "a column of the wrong type → 400 naming expected and got", ctx do
      columns =
        ArrowBody.vibration_columns(1..3)
        |> ArrowBody.put_column({"axis_x", Type.utf8(), ["a", "b", "c"]})

      assert %{
               "code" => "column_type_mismatch",
               "column" => "axis_x",
               "expected" => "float32",
               "got" => "utf8"
             } =
               refused(ctx, ArrowBody.encode(columns))
    end

    test "sequence headers that disagree with the sequence column → 400", ctx do
      assert %{"code" => "sequence_mismatch", "first" => 1, "last" => 3} =
               refused(ctx, ArrowBody.vibration(1..3), 1..4)

      assert %{"code" => "sequence_mismatch"} = refused(ctx, ArrowBody.vibration([1, 3, 2]), 1..3)
    end
  end

  describe "retries and replays" do
    test "an exact retry of the last batch is acknowledged and not written again", ctx do
      assert upload(ctx, 1..3).status == 204
      assert upload(ctx, 4..6).status == 204
      before = session(ctx)

      conn = upload(ctx, 4..6)
      assert conn.status == 204
      assert conn.resp_body == ""

      assert written_sequences() == [[1, 2, 3], [4, 5, 6]]
      assert session(ctx).batch_count == before.batch_count
      assert session(ctx).sequence_high_water == 6
    end

    test "a retry with rows appended writes only the new rows", ctx do
      assert upload(ctx, 1..3).status == 204
      assert upload(ctx, 4..6).status == 204

      # The device did not see the response to 4..6 and tries again
      # after two more rows came in.
      assert upload(ctx, 4..8).status == 204
      assert written_sequences() == [[1, 2, 3], [4, 5, 6], [7, 8]]

      assert [_, _, batch] = RecordingWriter.batches()
      assert {batch.sequence_start, batch.sequence_end} == {7, 8}

      session = session(ctx)
      assert session.sequence_high_water == 8
      assert session.last_sequence_start == 4

      # ... and again: the same extended batch, then extended further.
      assert upload(ctx, 4..8).status == 204
      assert upload(ctx, 4..9).status == 204
      assert written_sequences() == [[1, 2, 3], [4, 5, 6], [7, 8], [9]]

      assert upload(ctx, 10..11).status == 204
      assert length(RecordingWriter.batches()) == 5
    end

    test "a retry with rows appended honours gaps in the sequence column", ctx do
      first = ArrowBody.vibration([10, 12])
      assert post(ctx.device, :vibration, first, headers(ctx.schema, 10..12)).status == 204

      retry = ArrowBody.vibration([10, 12, 15, 16])
      assert post(ctx.device, :vibration, retry, headers(ctx.schema, 10..16)).status == 204
      assert written_sequences() == [[10, 12], [15, 16]]
    end

    test "an older batch, an overlap or a shortened retry → 409 with the high-water mark", ctx do
      assert upload(ctx, 1..3).status == 204
      assert upload(ctx, 4..6).status == 204

      for range <- [1..3, 2..3, 3..8, 5..6, 5..9, 6..6, 4..5, 0..9] do
        conn = upload(ctx, range)
        assert conn.status == 409, "expected #{inspect(range)} to be refused"

        assert %{"error" => "sequence_regression", "seen_high_water" => 6, "batch_start" => start} =
                 error(conn)

        assert start == range.first
      end

      assert written_sequences() == [[1, 2, 3], [4, 5, 6]]
      assert session(ctx).sequence_high_water == 6

      # What a device does with the 409: continue above the mark.
      assert upload(ctx, 7..9).status == 204
    end

    test "a batch the writer failed to store is written when retried", ctx do
      RecordingWriter.hook(fn _ -> {:error, :downstream_unavailable} end)

      capture_log(fn ->
        conn = upload(ctx, 1..3)
        assert conn.status == 500
        assert error(conn)["error"] == "writer_error"
      end)

      session = session(ctx)
      assert session.sequence_high_water == 0
      assert session.last_sequence_start == nil
      assert session.claim_token == nil
      assert session.batch_count == 0

      RecordingWriter.hook(nil)
      assert upload(ctx, 1..3).status == 204
      assert written_sequences() == [[1, 2, 3]]
    end

    test "a writer that raises does not leave the device locked out", ctx do
      RecordingWriter.hook(fn _ -> raise "boom" end)
      assert_raise RuntimeError, "boom", fn -> upload(ctx, 1..3) end
      assert session(ctx).claim_token == nil

      RecordingWriter.hook(nil)
      assert upload(ctx, 1..3).status == 204
    end

    test "sequences are per device and per stream", ctx do
      assert upload(ctx, 1..3).status == 204
      assert upload(%{ctx | device: device()}, 1..3).status == 204
      assert length(RecordingWriter.batches()) == 2
    end
  end

  describe "concurrent uploads" do
    test "the same batch sent many times at once is written exactly once", ctx do
      RecordingWriter.hook(fn _ ->
        Process.sleep(50)
        :ok
      end)

      statuses =
        1..24
        |> Task.async_stream(fn _ -> upload(ctx, 1..3).status end,
          max_concurrency: 24,
          timeout: 30_000
        )
        |> Enum.map(fn {:ok, status} -> status end)

      # One request wrote it. The others either waited their turn and
      # found it stored (204) or were told to come back (503).
      assert written_sequences() == [[1, 2, 3]]
      assert Enum.all?(statuses, &(&1 in [204, 503]))
      assert 204 in statuses
      assert 503 in statuses

      session = session(ctx)
      assert session.batch_count == 1
      assert session.sequence_high_water == 3
      assert session.claim_token == nil

      # Whoever got a 503 retries and is acknowledged.
      assert upload(ctx, 1..3).status == 204
      assert written_sequences() == [[1, 2, 3]]
    end

    test "racing different batches never store a row twice or regress the mark", ctx do
      ranges = [1..3, 1..3, 4..6, 4..6, 1..6, 7..9, 7..9, 4..9]

      for _round <- 1..5 do
        ranges
        |> Enum.shuffle()
        |> Task.async_stream(fn range -> upload(ctx, range).status end,
          max_concurrency: 8,
          timeout: 30_000
        )
        |> Stream.run()
      end

      stored = List.flatten(written_sequences())
      assert stored == Enum.uniq(stored)
      assert stored == Enum.sort(stored)
      assert session(ctx).sequence_high_water == List.last(stored)
    end

    test "503 carries retry-after, and an abandoned claim expires", ctx do
      parent = self()

      RecordingWriter.hook(fn _ ->
        send(parent, {:writing, self()})

        receive do
          :continue -> :ok
        end
      end)

      task = Task.async(fn -> upload(ctx, 1..3, claim_lease_ms: 200).status end)
      assert_receive {:writing, writer}, 5_000

      conn = upload(ctx, 1..3)
      assert conn.status == 503
      assert error(conn)["error"] == "upload_in_progress"
      assert get_resp_header(conn, "retry-after") == ["1"]

      # The first upload is still stuck. Once its lease runs out the
      # device's retry takes over.
      Process.sleep(250)
      RecordingWriter.hook(nil)
      assert upload(ctx, 1..3).status == 204

      # The stuck one finishes late: its rows are stored, its commit is
      # refused, and the mark stays where the retry put it.
      log =
        capture_log(fn ->
          send(writer, :continue)
          assert Task.await(task, 5_000) == 204
        end)

      assert log =~ "could not be advanced"
      assert session(ctx).sequence_high_water == 3
      assert session(ctx).batch_count == 1
    end
  end
end
