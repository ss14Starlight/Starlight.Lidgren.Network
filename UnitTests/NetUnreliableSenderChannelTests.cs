using System;
using System.Net;
using System.Reflection;
using Lidgren.Network;
using NUnit.Framework;

namespace UnitTests;

[TestFixture]
[TestOf(typeof(NetUnreliableSenderChannel))]
public sealed class NetUnreliableSenderChannelTests
{
	[Test]
	public void IgnoreMTUFragmentsMessageThatCannotFitUnfragmentedHeader()
	{
		var (peer, connection) = CreateConnectedPeer(NetUnreliableSizeBehaviour.IgnoreMTU);
		var message = CreateMessage(peer, 8192);

		var result = peer.SendMessage(message, connection, NetDeliveryMethod.Unreliable);

		Assert.Multiple(() =>
		{
			Assert.That(result, Is.EqualTo(NetSendResult.Sent),
				"Previously IgnoreMTU dropped a byte-aligned payload above the 16-bit bit-length limit.");
			Assert.That(message.m_fragmentGroup, Is.GreaterThan(0));
		});
	}

	[Test]
	public void IgnoreMTUPreservesSingleDatagramBehaviorWithinHeaderLimit()
	{
		var (peer, connection) = CreateConnectedPeer(NetUnreliableSizeBehaviour.IgnoreMTU);
		var message = CreateMessage(peer, 8191);

		var result = peer.SendMessage(message, connection, NetDeliveryMethod.Unreliable);

		Assert.Multiple(() =>
		{
			Assert.That(result, Is.EqualTo(NetSendResult.Sent));
			Assert.That(message.m_fragmentGroup, Is.Zero);
		});
	}

	[Test]
	public void DropAboveMTUUsesEncodedPacketSize()
	{
		var (peer, connection) = CreateConnectedPeer(NetUnreliableSizeBehaviour.DropAboveMTU);
		var message = CreateMessage(peer,
			connection.CurrentMTU - NetConstants.UnfragmentedMessageHeaderSize + 1);

		var result = peer.SendMessage(message, connection, NetDeliveryMethod.Unreliable);

		Assert.Multiple(() =>
		{
			Assert.That(message.LengthBytes, Is.LessThanOrEqualTo(connection.CurrentMTU),
				"The previous payload-only comparison allowed this over-MTU packet.");
			Assert.That(message.GetEncodedSize(), Is.GreaterThan(connection.CurrentMTU));
			Assert.That(result, Is.EqualTo(NetSendResult.Dropped));
		});
	}


	[Test]
	public void FragmentedMessageWithinWindowIsNotDropped()
	{
		var (peer, connection) = CreateConnectedPeer(NetUnreliableSizeBehaviour.NormalFragmentation, 700);
		// Roughly 200 fragments at this MTU, more than the old window of 128.
		var message = CreateMessage(peer, 200 * (connection.CurrentMTU - 12));

		var result = peer.SendMessage(message, connection, NetDeliveryMethod.Unreliable);

		Assert.Multiple(() =>
		{
			Assert.That(message.m_fragmentGroup, Is.GreaterThan(0));
			Assert.That(result, Is.EqualTo(NetSendResult.Sent));
			Assert.That(connection.Statistics.DroppedMessages, Is.Zero);
		});
	}

	[TestCase(0, 0)]
	[TestCase(0, 10)]
	[TestCase(1000, 100)]
	[TestCase(0, NetConstants.UnreliableWindowSize - 1)]
	[TestCase(900, NetConstants.UnreliableWindowSize)]
	public void AllowedSendsCountsMessagesInFlight(int windowStart, int inFlight)
	{
		var (_, connection) = CreateConnectedPeer(NetUnreliableSizeBehaviour.NormalFragmentation);
		var channel = new NetUnreliableSenderChannel(connection, NetConstants.UnreliableWindowSize, NetDeliveryMethod.Unreliable);
		SetField(channel, "m_windowStart", windowStart);
		SetField(channel, "m_sendStart", (windowStart + inFlight) % NetConstants.NumSequenceNumbers);

		Assert.That(channel.GetAllowedSends(), Is.EqualTo(NetConstants.UnreliableWindowSize - inFlight));
	}

	[TestCase(40, NetSendResult.Sent)]
	[TestCase(51, NetSendResult.Dropped)]
	public void FragmentedMessageIsDroppedWholeIfWindowIsShort(int fragments, NetSendResult expected)
	{
		var (peer, connection) = CreateConnectedPeer(NetUnreliableSizeBehaviour.NormalFragmentation, 700);

		Assert.That(connection.CanEnqueueFragments(NetDeliveryMethod.Unreliable, 0, 1));
		var channel = (NetUnreliableSenderChannel)connection.m_sendChannels[(int)NetDeliveryMethod.Unreliable - 1]!;
		SetField(channel, "m_sendStart", NetConstants.UnreliableWindowSize - 50);

		var message = CreateMessage(peer, fragments * (connection.CurrentMTU - 12) - 64);
		var result = peer.SendMessage(message, connection, NetDeliveryMethod.Unreliable);

		Assert.Multiple(() =>
		{
			Assert.That(result, Is.EqualTo(expected));
			if (expected == NetSendResult.Sent)
			{
				Assert.That(channel.QueuedSendsCount, Is.GreaterThan(1).And.LessThanOrEqualTo(50));
				Assert.That(connection.Statistics.DroppedMessages, Is.Zero);
			}
			else
			{
				// Previously the fragments that fit were still queued and only the rest dropped.
				Assert.That(channel.QueuedSendsCount, Is.Zero);
				Assert.That(connection.Statistics.DroppedMessages, Is.GreaterThan(50));
			}
		});
	}

	// Starlight-start
	[TestCase(NetConstants.UnreliableWindowSize, 1)]
	[TestCase(NetConstants.UnreliableWindowSize - 10, 30)]
	public void StalledWindowRecoversWithoutAcks(int inFlight, int count)
	{
		var (_, channel) = CreateFullChannel();
		SetField(channel, "m_sendStart", inFlight);

		Assert.That(channel.HasRoomFor(count), Is.False);
		channel.SendQueuedMessages(100);
		channel.SendQueuedMessages(100 + NetUnreliableSenderChannel.StallTimeout - 0.1);
		Assert.That(channel.HasRoomFor(count), Is.False, "Window was reset too early.");

		channel.SendQueuedMessages(100 + NetUnreliableSenderChannel.StallTimeout + 0.1);
		Assert.That(channel.GetAllowedSends(), Is.EqualTo(NetConstants.UnreliableWindowSize));
	}

	[Test]
	public void AckRestartsStallTimeout()
	{
		var (_, channel) = CreateFullChannel();

		Assert.That(channel.HasRoomFor(10), Is.False);
		channel.SendQueuedMessages(100);
		channel.ReceiveAcknowledge(101, 0);

		Assert.That(channel.HasRoomFor(10), Is.False);
		channel.SendQueuedMessages(101);
		channel.SendQueuedMessages(102.5);
		Assert.That(channel.GetAllowedSends(), Is.EqualTo(1));
	}

	[Test]
	public void DropOnFullWindowRequestsFlush()
	{
		var (peer, channel) = CreateFullChannel();

		peer.m_needFlushSendQueue = false;
		Assert.That(channel.HasRoomFor(1), Is.False);
		Assert.That(peer.m_needFlushSendQueue);

		peer.m_needFlushSendQueue = false;
		Assert.That(channel.Enqueue(CreateMessage(peer, 10)), Is.EqualTo(NetSendResult.Dropped));
		Assert.That(peer.m_needFlushSendQueue);
	}

	[TestCase(1000, 0, 0)]
	[TestCase(1000, 0, 1000)]
	[TestCase(1000, 10, 20)]
	public void AckForMessageNotInFlightIsIgnored(int windowStart, int inFlight, int ack)
	{
		var (_, channel) = CreateFullChannel();
		SetField(channel, "m_windowStart", windowStart);
		SetField(channel, "m_sendStart", (windowStart + inFlight) % NetConstants.NumSequenceNumbers);

		channel.ReceiveAcknowledge(100, ack);

		Assert.That(channel.GetAllowedSends(), Is.EqualTo(NetConstants.UnreliableWindowSize - inFlight));
	}

	private static (NetPeer Peer, NetUnreliableSenderChannel Channel) CreateFullChannel()
	{
		var (peer, connection) = CreateConnectedPeer(NetUnreliableSizeBehaviour.NormalFragmentation);
		var channel = new NetUnreliableSenderChannel(connection, NetConstants.UnreliableWindowSize, NetDeliveryMethod.Unreliable);
		SetField(channel, "m_sendStart", NetConstants.UnreliableWindowSize);
		return (peer, channel);
	}
	// Starlight-end

	private static void SetField(NetUnreliableSenderChannel channel, string name, int value)
	{
		var field = typeof(NetUnreliableSenderChannel).GetField(name, BindingFlags.Instance | BindingFlags.NonPublic);
		Assert.That(field, Is.Not.Null);
		field!.SetValue(channel, value);
	}

	private static (NetPeer Peer, NetConnection Connection) CreateConnectedPeer(NetUnreliableSizeBehaviour sizeBehaviour, int? mtu = null)
	{
		var config = new NetPeerConfiguration(nameof(NetUnreliableSenderChannelTests))
		{
			UnreliableSizeBehaviour = sizeBehaviour
		};
		if (mtu != null)
			config.MaximumTransmissionUnit = mtu.Value;
		var peer = new NetPeer(config);
		InitializePools(peer);
		var connection = new NetConnection(peer, new IPEndPoint(IPAddress.Loopback, 12345));
		connection.InitExpandMTU(NetTime.Now);
		connection.m_status = NetConnectionStatus.Connected;
		return (peer, connection);
	}

	private static NetOutgoingMessage CreateMessage(NetPeer peer, int byteCount)
	{
		var message = peer.CreateMessage(byteCount);
		message.Zero(byteCount);
		return message;
	}

	private static void InitializePools(NetPeer peer)
	{
		var method = typeof(NetPeer).GetMethod("InitializePools", BindingFlags.Instance | BindingFlags.NonPublic);
		Assert.That(method, Is.Not.Null);
		method!.Invoke(peer, Array.Empty<object>());
	}
}
