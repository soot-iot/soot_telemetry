defmodule SootTelemetry.Ingest.DeviceTest do
  use ExUnit.Case, async: false

  import Plug.Conn
  import Plug.Test

  alias AshPki.Plug.MTLS.Actor
  alias SootTelemetry.Ingest.Device

  @id "0193b3a0-0000-7000-8000-000000000001"
  @tenant "0193b3a0-0000-7000-8000-000000000002"

  describe "from_term/1" do
    test "takes :id and :tenant_id from any map or struct" do
      assert {:ok, %Device{id: @id, tenant_id: @tenant}} =
               Device.from_term(%{id: @id, tenant_id: @tenant, anything: :else})

      assert {:ok, %Device{id: @id, tenant_id: nil}} = Device.from_term(%{id: @id})
      assert {:ok, %Device{tenant_id: nil}} = Device.from_term(%{id: @id, tenant_id: nil})

      assert {:ok, %Device{id: @id, tenant_id: @tenant}} =
               Device.from_term(%SootCore.Device{
                 id: @id,
                 tenant_id: @tenant,
                 state: :operational
               })
    end

    test "refuses values that do not meet the contract" do
      for value <- [nil, "device", %{}, %{id: nil}, %{id: ""}, %{id: 7}, %{id: @id, tenant_id: 7}] do
        assert Device.from_term(value) == {:error, :invalid_device}
      end
    end

    test "a :state other than :operational is refused" do
      for state <- [:unprovisioned, :bootstrapped, :quarantined, :retired] do
        assert Device.from_term(%{id: @id, tenant_id: @tenant, state: state}) ==
                 {:error, {:device_not_operational, state}}
      end
    end
  end

  describe "fetch/2" do
    test "reads the default assign, or the one named by :device_assign" do
      device = %{id: @id, tenant_id: @tenant}

      assert {:ok, %Device{id: @id}} =
               conn(:post, "/") |> assign(:soot_core_device, device) |> Device.fetch()

      assert {:ok, %Device{id: @id}} =
               conn(:post, "/")
               |> assign(:jwt_device, device)
               |> Device.fetch(device_assign: :jwt_device)

      assert {:error, :unauthenticated} = Device.fetch(conn(:post, "/"))

      assert {:error, :unauthenticated} =
               conn(:post, "/")
               |> assign(:soot_core_device, device)
               |> Device.fetch(device_assign: :jwt_device)
    end
  end

  describe "fetch/2 behind AshPki.Plug.MTLS only" do
    setup do
      # The ETS table only exists once a device has been written.
      on_exit(fn ->
        for table <- [SootCore.Device, SootCore.Tenant], :ets.whereis(table) != :undefined do
          :ets.delete_all_objects(table)
        end
      end)

      :ok
    end

    defp mtls_conn(certificate_id) do
      actor = %Actor{
        certificate_id: certificate_id,
        issuer_id: nil,
        subject_dn: "/CN=device-001",
        serial: "1",
        fingerprint: "deadbeef",
        san: [],
        pem: "",
        raw_cert: nil
      }

      conn(:post, "/") |> assign(:ash_pki_actor, actor)
    end

    # The resolver only resolves devices of an `:active` tenant, so the
    # device needs a real tenant row.
    defp seed_device!(attrs, tenant_status \\ :active) do
      n = System.unique_integer([:positive])

      tenant =
        Ash.Seed.seed!(SootCore.Tenant, %{
          slug: "tenant-#{n}",
          name: "Tenant #{n}",
          status: tenant_status
        })

      Ash.Seed.seed!(
        SootCore.Device,
        Map.merge(%{tenant_id: tenant.id, serial: "SN-#{n}"}, attrs)
      )
    end

    test "the certificate is resolved to its soot_core device" do
      certificate_id = Ash.UUID.generate()
      device = seed_device!(%{state: :operational, operational_certificate_id: certificate_id})

      assert {:ok, %Device{id: id, tenant_id: tenant_id}} =
               Device.fetch(mtls_conn(certificate_id))

      assert id == device.id
      assert tenant_id == device.tenant_id
    end

    test "a renewed certificate resolves to the same device id" do
      first = Ash.UUID.generate()
      device = seed_device!(%{state: :operational, operational_certificate_id: first})
      assert {:ok, %Device{id: id}} = Device.fetch(mtls_conn(first))

      second = Ash.UUID.generate()
      Ash.Seed.update!(device, %{operational_certificate_id: second})
      assert {:ok, %Device{id: ^id}} = Device.fetch(mtls_conn(second))
      assert {:error, :unknown_device} = Device.fetch(mtls_conn(first))
    end

    test "a certificate no device holds is :unknown_device" do
      assert {:error, :unknown_device} = Device.fetch(mtls_conn(Ash.UUID.generate()))
    end

    test "a device still on its bootstrap certificate may not ingest" do
      certificate_id = Ash.UUID.generate()
      seed_device!(%{state: :bootstrapped, bootstrap_certificate_id: certificate_id})

      assert {:error, {:device_not_operational, :bootstrapped}} =
               Device.fetch(mtls_conn(certificate_id))
    end

    test "a device of a suspended tenant is :unknown_device" do
      certificate_id = Ash.UUID.generate()

      seed_device!(
        %{state: :operational, operational_certificate_id: certificate_id},
        :suspended
      )

      assert {:error, :unknown_device} = Device.fetch(mtls_conn(certificate_id))
    end

    test "a custom :device_assign does not fall back to the certificate" do
      certificate_id = Ash.UUID.generate()
      seed_device!(%{state: :operational, operational_certificate_id: certificate_id})

      assert {:error, :unauthenticated} =
               Device.fetch(mtls_conn(certificate_id), device_assign: :jwt_device)
    end
  end
end
