using System;

// ReSharper disable once CheckNamespace
namespace Lidgren.Network
{
	internal sealed partial class NetUnreliableSenderChannel
	{
		internal const double StallTimeout = 2;

		private volatile bool m_blocked;
		private double? m_blockedSince;

		private int InFlight
			=> (m_sendStart + NetConstants.NumSequenceNumbers - m_windowStart) % NetConstants.NumSequenceNumbers;

		private void MarkBlocked()
		{
			m_blocked = true;
			m_connection.m_peer.m_needFlushSendQueue = true;
		}

		private void ClearBlocked()
		{
			m_blocked = false;
			m_blockedSince = null;
		}

		private void ResetStalledWindow(double now)
		{
			if (!m_blocked)
				return;

			m_blockedSince ??= now;
			if (now - m_blockedSince.Value < Math.Max(StallTimeout, m_connection.GetResendDelay()))
				return;

			m_windowStart = m_sendStart;
			m_receivedAcks.Clear();
			ClearBlocked();
		}
	}
}
