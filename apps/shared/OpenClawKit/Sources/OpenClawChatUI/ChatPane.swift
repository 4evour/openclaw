import SwiftUI

/// The pane a host shows the chat in, beside a sidebar that opens and closes.
@Observable
public final class OpenClawChatPane {
    /// The sidebar takes `sidebarWidth` from the pane's leading edge.
    public var isInset: Bool
    /// Zero while the host does not slide the chat.
    public var sidebarWidth: CGFloat = 0
    /// Matches the host's slide.
    public var animation: Animation?

    public init(isInset: Bool) {
        self.isInset = isInset
    }
}

extension EnvironmentValues {
    @Entry public var openClawChatPane: OpenClawChatPane?
}

#if os(iOS)
import UIKit

/// Marks the parts of the chat that a host's slide treats differently from the page.
public final class OpenClawChatPaneAnchor: UIView {
    public enum Part {
        /// Spans the messages' column, whose margins depend on the pane's width.
        case column
        /// A row on the column's trailing edge: the person's own message.
        case ownMessage
        case composer
    }

    public let part: Part

    init(part: Part) {
        self.part = part
        super.init(frame: .zero)
    }

    @available(*, unavailable)
    required init?(coder _: NSCoder) {
        fatalError("init(coder:) is not supported")
    }
}

struct ChatPaneAnchor: UIViewRepresentable {
    let part: OpenClawChatPaneAnchor.Part

    func makeUIView(context _: Context) -> OpenClawChatPaneAnchor {
        let anchor = OpenClawChatPaneAnchor(part: self.part)
        anchor.isUserInteractionEnabled = false
        anchor.accessibilityElementsHidden = true
        return anchor
    }

    func updateUIView(_: OpenClawChatPaneAnchor, context _: Context) {}
}

/// Stretches or shrinks the composer from its leading edge while the chat slides. The pane already has its
/// final width, so only the composer lays out per frame.
struct ChatComposerPaneEdge: ViewModifier {
    @Environment(\.openClawChatPane) private var pane

    func body(content: Content) -> some View {
        let inset = self.pane.map { $0.isInset ? $0.sidebarWidth : 0 } ?? 0
        // The composer follows the edge; animating its own new width as well would move it twice.
        content
            .transaction(value: self.pane?.isInset) { $0.animation = nil }
            .modifier(Edge(inset: inset, target: inset))
            .animation(self.pane?.animation, value: self.pane?.isInset)
            .background { ChatPaneAnchor(part: .composer) }
    }

    private struct Edge: ViewModifier, Animatable {
        nonisolated var inset: CGFloat
        let target: CGFloat

        nonisolated var animatableData: CGFloat {
            get { self.inset }
            set { self.inset = newValue }
        }

        func body(content: Content) -> some View {
            content.padding(.leading, self.inset - self.target)
        }
    }
}
#endif
