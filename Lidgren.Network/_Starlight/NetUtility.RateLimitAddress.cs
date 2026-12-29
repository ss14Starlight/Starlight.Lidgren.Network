using System;
using System.Net;
using System.Net.Sockets;

// ReSharper disable once CheckNamespace
namespace Lidgren.Network
{
	public static partial class NetUtility
	{
		internal static IPAddress GetRateLimitAddress(IPAddress address)
		{
			if (address.AddressFamily != AddressFamily.InterNetworkV6
				|| address.IsIPv4MappedToIPv6
				|| address.IsIPv6LinkLocal
				|| IPAddress.IsLoopback(address))
			{
				return address;
			}

			var bytes = address.GetAddressBytes();
			Array.Clear(bytes, 8, 8);
			return new IPAddress(bytes);
		}
	}
}
